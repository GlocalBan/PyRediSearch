import asyncio
import json
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from redis.asyncio import Redis
from redis.exceptions import NoPermissionError

from pyredisearch import backup
from pyredisearch.access import NOAUTH, NOPERM, WRONGPASS, Access, generate, read_token
from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import OK, PONG, encode
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Value


@pytest.fixture
def accounts(tmp_path: Path) -> Path:
    root = tmp_path / "accounts"
    generate(root)
    return root


async def exchange(port: int, *requests: tuple[bytes, ...]) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(b"".join(map(encode, requests)))
        return await asyncio.wait_for(reader.read(), 2)
    finally:
        writer.close()
        await writer.wait_closed()


async def test_clients_get_separate_permissions_and_tokens_stay_out_of_the_log(
    accounts: Path, tmp_path: Path
) -> None:
    path = tmp_path / "data.aof"
    access = Access.load(accounts / "users.acl")
    server = Server(Database(journal=Journal(path, "always"), access=access))
    port = await server.start()
    read = read_token(accounts / "default.token")
    write = read_token(accounts / "writer.token")

    def client(name: str | None, token: bytes) -> Redis:
        return Redis(
            host="127.0.0.1", port=port, protocol=2, username=name, password=token.decode("ascii")
        )

    try:
        async with (
            client(None, read) as reader,
            client("writer", write) as writer,
            client("admin", read_token(accounts / "admin.token")) as admin,
        ):
            assert await exchange(port, (b"GET", b"k"), (b"QUIT",)) == NOAUTH + OK
            assert await writer.set("key", "value")
            assert await reader.get("key") == b"value"
            send: Callable[..., Awaitable[object]] = writer.execute_command
            search: Callable[..., Awaitable[object]] = reader.execute_command
            assert await send("FT.ADD", "id", "điện toán") == b"OK"
            assert await search("FT.SEARCH", "dien toan", "NOACCENTS") == [1, b"id"]
            with pytest.raises(NoPermissionError):
                await reader.set("key", "forbidden")
            with pytest.raises(NoPermissionError):
                await send("REPLICAOF", "127.0.0.1", 6380)
            with pytest.raises(NoPermissionError):
                await send("BGREWRITEAOF")
            assert await admin.config_get("appendonly") == {"appendonly": "yes"}
            assert (await reader.info())["replication_offset"] == 2
            assert server.db.replication.task is None
    finally:
        await server.close()
    image = path.read_bytes()
    assert image and read not in image and write not in image and b"AUTH" not in image


async def test_reauthentication_discards_old_rights_and_transaction(accounts: Path) -> None:
    server = Server(Database(access=Access.load(accounts / "users.acl")))
    port = await server.start()
    admin = (b"AUTH", b"admin", read_token(accounts / "admin.token"))
    reader = (b"AUTH", read_token(accounts / "default.token"))
    writer = (b"AUTH", b"writer", read_token(accounts / "writer.token"))
    invalid = (b"AUTH", b"admin", reader[1])
    write = (b"SET", b"k", b"v")
    change = (b"REPLICAOF", b"127.0.0.1", b"6380")
    try:
        denied = await exchange(
            port,
            write,
            admin,
            (b"WATCH", b"k"),
            (b"MULTI",),
            write,
            reader,
            (b"EXEC",),
            change,
            write,
            (b"PING",),
            invalid,
            write,
            (b"QUIT",),
        )
        assert denied == (
            NOAUTH + OK * 3 + b"+QUEUED\r\n" + OK + NOPERM * 3 + PONG + WRONGPASS + NOAUTH + OK
        )
        assert not server.db.sessions.watches and not server.db.store.nodes
        assert server.db.replication.task is None
        assert await exchange(port, writer, (b"MULTI",), write, change, (b"EXEC",), (b"QUIT",)) == (
            OK * 2 + b"+QUEUED\r\n" + NOPERM + b"-EXECABORT transaction discarded\r\n" + OK
        )
        assert await exchange(port, invalid, invalid, invalid, admin, write) == WRONGPASS * 3
        assert not server.db.store.nodes
        assert (await exchange(port, (b"PY.SYNC",))).startswith(b"-NOPERM")
        assert not server.db.replication.feeds
    finally:
        await server.close()


async def test_separate_replica_account_for_live_sync_and_backup(
    accounts: Path, tmp_path: Path
) -> None:
    access = Access.load(accounts / "users.acl")
    server, follower = Server(Database(access=access)), Server(Database(access=access))
    port = await server.start(replication_port=0)
    sync = server.replication_port
    assert sync
    admin = (b"AUTH", b"admin", read_token(accounts / "admin.token"))
    token = read_token(accounts / "replica.token")
    try:
        assert await exchange(sync, (b"PY.SYNC",)) == NOAUTH
        assert await exchange(sync, admin, (b"PY.SYNC",)) == WRONGPASS
        assert await exchange(port, (b"AUTH", b"replica", token), (b"GET", b"k"), (b"QUIT",)) == (
            WRONGPASS + NOAUTH + OK
        )
        assert not server.db.replication.history
        assert await exchange(port, admin, (b"SET", b"k", b"v"), (b"QUIT",)) == OK * 3
        out = tmp_path / "backup.aof"
        with pytest.raises(ValueError, match="authentication"):
            await asyncio.to_thread(backup.create, out, sync, 1024, admin[-1])
        assert not out.exists()
        report = await asyncio.to_thread(backup.create, out, sync, 1024, token)
        assert report["keys"] == 1 and token not in out.read_bytes()
        follower.db.replication.follow("127.0.0.1", sync, token)
        async with asyncio.timeout(3):
            for _ in range(100):
                if follower.db.replication.online:
                    break
                await asyncio.sleep(0.01)
        assert follower.db.replication.online
        assert follower.db.store.get(b"k") == Value(b"v")
    finally:
        await follower.close()
        await server.close()


async def run_cli(*args: str) -> tuple[int, bytes, bytes]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        out, err = await asyncio.wait_for(process.communicate(), 5)
        assert process.returncode is not None
        return process.returncode, out, err
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()


async def test_cli_tokens_never_appear_in_process_output(tmp_path: Path) -> None:
    root = tmp_path / "new"
    assert await run_cli("pyredisearch.access", str(root)) == (0, b"", b"")
    acl = root / "users.acl"
    source = Server(Database(access=Access.load(acl)))
    await source.start(replication_port=0)
    try:
        sync = str(source.replication_port)
        out = tmp_path / "image.aof"
        command = ("pyredisearch.backup", "create", str(out), "--port", sync, "--token-file")
        replica = root / "replica.token"
        code, stdout, stderr = await run_cli(*command, str(root / "admin.token"))
        assert code and not stdout and not out.exists()
        assert b"authentication" in stderr and read_token(root / "admin.token") not in stderr
        code, stdout, stderr = await run_cli(*command, str(replica))
        assert not code and not stderr and json.loads(stdout)["keys"] == 0
        assert read_token(replica) not in stdout
    finally:
        await source.close()
    acl.write_bytes(read_token(root / "admin.token"))
    args = ("pyredisearch", "--no-aof", "--port", "0", "--acl-file", str(acl))
    code, stdout, stderr = await run_cli(*args)
    assert code == 2 and not stdout and read_token(root / "admin.token") not in stderr
    code, _, stderr = await run_cli(*args, "--host", "0.0.0.0")
    assert code == 2 and b"loopback" in stderr
    code, _, stderr = await run_cli(*args, "--upstream-token-file", str(replica))
    assert code == 2 and b"replicaof" in stderr


async def test_read_account_cannot_see_events_from_previous_login(accounts: Path) -> None:
    server = Server(Database(access=Access.load(accounts / "users.acl")))
    port = await server.start()
    writer = (b"AUTH", b"writer", read_token(accounts / "writer.token"))
    reader = (b"AUTH", read_token(accounts / "default.token"))
    try:
        result = await exchange(
            port,
            writer,
            (b"SUBSCRIBE", b"news"),
            reader,
            (b"SUBSCRIBE", b"news"),
            (b"PING",),
            (b"QUIT",),
        )
        assert (
            result
            == OK + b"*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n" + OK + NOPERM + PONG + OK
        )
        assert not server.db.sessions.subscribers
    finally:
        await server.close()


@pytest.mark.parametrize(
    "trailer", [b"*", encode((b"PY.SYNC",)), encode((b"PY.SYNC", b"", bytes(8)))]
)
async def test_sync_auth_requires_a_separate_handshake(accounts: Path, trailer: bytes) -> None:
    server = Server(Database(access=Access.load(accounts / "users.acl")))
    token = read_token(accounts / "replica.token")
    # Put the trailer in the same read regardless of TCP segmentation on the host.
    reader = asyncio.StreamReader()
    reader.feed_data(encode((b"AUTH", b"replica", token)) + trailer)
    reader.feed_eof()
    writer = Mock(spec=asyncio.StreamWriter)
    writer.wait_closed = AsyncMock()
    await server.handle(reader, writer, sync_only=True)
    writer.write.assert_called_once_with(b"-ERR expected AUTH before PY.SYNC\r\n")
    writer.close.assert_called_once()
    assert not server.db.replication.history
    assert not server.db.replication.feeds
