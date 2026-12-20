import asyncio
import shutil
import ssl
import subprocess
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from redis.asyncio import Redis

from dashboard.app import events
from pyredisearch import backup
from pyredisearch.access import Access, generate, read_token
from pyredisearch.protocol.resp import OK, PONG, encode
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import CommandError, Value
from pyredisearch.transport import client_tls, server_tls


@pytest.fixture
def material(tmp_path: Path) -> tuple[Path, Path, Path]:
    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("openssl required for an ephemeral test certificate")
    cert = tmp_path / "local.crt"
    key = tmp_path / "local.key"
    accounts = tmp_path / "users"
    generate(accounts)
    subprocess.run(
        [
            openssl,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1,DNS:localhost",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        check=True,
        capture_output=True,
    )
    key.chmod(0o600)
    return cert, key, accounts


def test_server_rejects_exposed_key(material: tuple[Path, Path, Path]) -> None:
    cert, key, _ = material
    key.chmod(0o644)
    with pytest.raises(ValueError):
        server_tls(cert, key)


async def test_tls_requires_a_trusted_peer_and_checks_names(
    material: tuple[Path, Path, Path],
) -> None:
    cert, key, root = material
    server = Server(Database(access=Access.load(root / "users.acl")))
    port = await server.start(tls=server_tls(cert, key))
    try:
        async with asyncio.timeout(6):
            for context, host in [
                (ssl.create_default_context(), "127.0.0.1"),
                (client_tls(cert), "mismatch.invalid"),
            ]:
                with pytest.raises(ssl.SSLCertVerificationError):
                    await asyncio.open_connection(
                        "127.0.0.1", port, ssl=context, server_hostname=host
                    )
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(encode((b"PING",)))
            try:
                assert await reader.read(1) == b""
            except ConnectionError:
                pass
            writer.close()
            assert server.db.commands == 0
            async with Redis(
                host="127.0.0.1",
                port=port,
                protocol=2,
                password=read_token(root / "default.token").decode("ascii"),
                ssl=True,
                ssl_ca_certs=str(cert),
                ssl_check_hostname=True,
            ) as client:
                command: Callable[..., Awaitable[object]] = client.execute_command
                assert await command("PING") is True
    finally:
        await server.close()


async def test_tls_replication_reconnect_and_verified_backup(
    material: tuple[Path, Path, Path], tmp_path: Path
) -> None:
    cert, key, root = material
    access = Access.load(root / "users.acl")
    primary = Server(Database(access=access))
    replica = Server(Database(access=access))
    tls = client_tls(cert)
    port = await primary.start(replication_port=0, tls=server_tls(cert, key))
    sync = primary.replication_port
    assert sync
    token = read_token(root / "replica.token")
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port, ssl=tls)
        try:
            writer.write(encode((b"AUTH", b"writer", read_token(root / "writer.token"))))
            writer.write(encode((b"SET", b"k", b"v")))
            assert await asyncio.wait_for(reader.readexactly(10), 3) == OK * 2
            link = replica.db.replication
            link.follow("127.0.0.1", sync, token, tls=tls)
            for _ in range(200):
                if link.online:
                    break
                await asyncio.sleep(0.01)
            assert link.online and replica.db.store.get(b"k") == Value(b"v")
            next(iter(primary.db.replication.feeds)).writer.transport.abort()
            writer.write(encode((b"SET", b"k", b"updated")))
            assert await asyncio.wait_for(reader.readline(), 3) == OK
            for _ in range(300):
                if link.partials and link.online:
                    break
                await asyncio.sleep(0.01)
            assert link.partials == 1 and replica.db.store.get(b"k") == Value(b"updated")
            report = await asyncio.to_thread(
                backup.create, tmp_path / "verified.aof", sync, 2048, token, tls=tls
            )
            assert report["keys"] == 1 and report["offset"] == 2
            path = tmp_path / "rejected.aof"
            with pytest.raises(ssl.SSLCertVerificationError):
                await asyncio.to_thread(
                    backup.create, path, sync, 2048, token, tls=ssl.create_default_context()
                )
            assert not path.exists()
        finally:
            writer.close()
            await writer.wait_closed()
    finally:
        await replica.close()
        await primary.close()


async def test_tls_cli_handshake_and_shutdown(material: tuple[Path, Path, Path]) -> None:
    cert, key, root = material
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "pyredisearch",
        "--no-aof",
        "--port",
        "0",
        "--acl-file",
        str(root / "users.acl"),
        "--tls-cert",
        str(cert),
        "--tls-key",
        str(key),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        assert process.stdout
        ready = await asyncio.wait_for(process.stdout.readline(), 4)
        assert ready.startswith(b"READY ")
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", int(ready.split()[2]), ssl=client_tls(cert)
        )
        try:
            writer.write(encode((b"AUTH", read_token(root / "default.token"))) + encode((b"PING",)))
            assert await asyncio.wait_for(reader.readexactly(len(OK + PONG)), 3) == OK + PONG
        finally:
            writer.close()
            await writer.wait_closed()
    finally:
        if process.returncode is None:
            process.terminate()
        out, err = await asyncio.wait_for(process.communicate(), 5)
    assert process.returncode == 0 and not out and not err


async def test_plaintext_with_credentials_requires_loopback(tmp_path: Path) -> None:
    root = tmp_path / "accounts"
    generate(root)
    server = Server(Database(access=Access.load(root / "users.acl")))
    with pytest.raises(ValueError, match="loopback"):
        await server.start(host="0.0.0.0")
    with pytest.raises(CommandError, match="TLS"):
        server.db.replication.follow("example.invalid", 6390, read_token(root / "replica.token"))
    assert not server.db.replication.task and not server.listener


@pytest.mark.parametrize(
    "args",
    [
        ("--tls-cert", "missing"),
        ("--tls-key", "missing"),
        ("--tls-cert", "missing", "--tls-key", "missing"),
        ("--upstream-ca", "missing"),
    ],
)
async def test_invalid_tls_config_never_starts_plaintext(args: tuple[str, ...]) -> None:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "pyredisearch",
        "--no-aof",
        "--port",
        "0",
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        out, err = await asyncio.wait_for(process.communicate(), 5)
        assert not out and process.returncode == 2 and b"error:" in err
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()


async def test_dashboard_uses_verified_tls_for_live_info(
    material: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    cert, key, root = material
    server = Server(Database(access=Access.load(root / "users.acl")))
    port = await server.start(tls=server_tls(cert, key))
    monkeypatch.setenv("PYREDIS_HOST", "127.0.0.1")
    monkeypatch.setenv("PYREDIS_PORT", str(port))
    monkeypatch.setenv("PYREDIS_TLS_CA", str(cert))
    monkeypatch.setenv("PYREDIS_TOKEN_FILE", str(root / "default.token"))
    feed = events()
    try:
        assert '"role": "master"' in await asyncio.wait_for(anext(feed), 3)
    finally:
        await feed.aclose()
        await server.close()


async def test_redis_cli_tls_roles_and_vietnamese_search(
    material: tuple[Path, Path, Path],
) -> None:
    cli = shutil.which("redis-cli")
    if cli is None:
        pytest.skip("redis-cli required for the native client test")
    cert, key, root = material
    server = Server(Database(access=Access.load(root / "users.acl")))
    port = await server.start(tls=server_tls(cert, key))

    async def call(user: str, *args: str) -> bytes:
        token = await asyncio.to_thread(read_token, root / f"{user}.token")
        process = await asyncio.create_subprocess_exec(
            cli,
            "-2",
            "--raw",
            "--tls",
            "--cacert",
            str(cert),
            "-h",
            "127.0.0.1",
            "-p",
            str(port),
            "--user",
            user,
            *args,
            env={"REDISCLI_AUTH": token.decode("ascii")},
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await asyncio.wait_for(process.communicate(), 5)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        assert process.returncode == 0 and not err
        return out.rstrip(b"\n")

    try:
        assert await call("writer", "SET", "k", "v") == b"OK"
        for cmd in ("GETEX", "GETDEL"):
            assert await call("default", cmd, "k") == b"NOPERM command not allowed"
        assert await call("writer", "GETEX", "k", "EX", "60") == b"v"
        assert await call("writer", "GETDEL", "k") == b"v"
        for cmd in ("MSET", "MSETNX"):
            assert await call("default", cmd, "a", "1", "b", "2") == b"NOPERM command not allowed"
        assert await call("writer", "MSETNX", "a", "1", "b", "2") == b"1"
        assert await call("writer", "MSETNX", "a", "3", "c", "4") == b"0"
        assert await call("default", "MGET", "b", "c", "a") == b"2\n\n1"
        assert await call("writer", "MSET", "b", "5", "a", "6") == b"OK"
        assert await call("default", "MGET", "a", "b") == b"6\n5"
        assert await call("default", "INCR", "hits") == b"NOPERM command not allowed"
        assert await call("writer", "INCR", "hits") == b"1"
        assert await call("writer", "INCRBY", "hits", "10") == b"11"
        assert await call("writer", "DECR", "hits") == b"10"
        assert await call("writer", "DECRBY", "hits", "-1") == b"11"
        assert await call("writer", "FT.ADD", "doc", "Điện toán") == b"OK"
        assert await call("default", "FT.DEL", "doc") == b"NOPERM command not allowed"
        assert await call("default", "FT.SEARCH", "dien toan") == b"0"
        assert await call("default", "FT.SEARCH", "dien toan", "NOACCENTS") == b"1\ndoc"
        assert await call("default", "FT.SUGGEST", "di", "NOACCENTS", "1") == "điện".encode()
    finally:
        await server.close()


async def test_large_nested_binary_reply_over_tls(material: tuple[Path, Path, Path]) -> None:
    cert, key, _ = material
    server = Server(Database())
    port = await server.start(tls=server_tls(cert, key))
    body = bytes(range(256)) * 4096
    try:
        async with Redis(
            host="127.0.0.1", port=port, protocol=2, ssl=True, ssl_ca_certs=str(cert)
        ) as client:
            assert await client.set("k", body)
            async with client.pipeline() as pipe:
                pipe.mget("k", "missing", "k")
                pipe.getdel("k")
                pipe.get("k")
                assert await pipe.execute() == [[body, None, body], body, None]
            assert await client.get("k") is None
    finally:
        await server.close()
