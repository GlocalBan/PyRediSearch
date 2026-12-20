import asyncio
import sys
from pathlib import Path

import pytest

from pyredisearch import backup
from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import OK, PONG, encode
from pyredisearch.protocol.sync import HELLO, OFFSET, read_manifest
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server


async def exchange(port: int, wire: bytes) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(wire)
        async with asyncio.timeout(2):
            return await reader.read()
    finally:
        writer.close()
        await writer.wait_closed()


async def test_dedicated_port_does_not_execute_data_commands(tmp_path: Path) -> None:
    server = Server(Database())
    data = await server.start(replication_port=0)
    sync = server.replication_port
    assert sync and sync != data
    try:
        write = encode((b"SET", b"k", b"v"))
        v1 = encode((b"PY.SYNC",))
        v2 = encode((b"PY.SYNC", b"", OFFSET.pack(0)))
        for request in (v1, v2):
            assert (await exchange(data, request + write)).startswith(b"-NOPERM")
        assert (await exchange(sync, write + v1)).startswith(b"-ERR")
        assert (await exchange(sync, v2 + write)).startswith(b"-ERR")
        assert not server.db.store.nodes
        assert not server.db.replication.feeds
        assert not server.db.replication.history
        assert await exchange(data, write + encode((b"QUIT",))) == OK * 2
        reader, writer = await asyncio.open_connection("127.0.0.1", sync)
        try:
            writer.write(v1)
            assert await asyncio.wait_for(reader.readline(), 2) == HELLO
        finally:
            writer.close()
            await writer.wait_closed()
        report = await asyncio.to_thread(backup.create, tmp_path / "backup.aof", sync, 1024)
        assert report["keys"] == 1
        assert await exchange(data, encode((b"PING",)) + encode((b"QUIT",))) == PONG + OK
    finally:
        await server.close()
    for port in (sync, data):
        with pytest.raises(OSError):
            await asyncio.open_connection("127.0.0.1", port)


async def test_second_bind_failure_releases_primary_socket_and_journal(tmp_path: Path) -> None:
    path = tmp_path / "journal"
    server = Server(Database(journal=Journal(path, "no")))
    async with await asyncio.start_server(lambda r, w: w.close(), "127.0.0.1", 0) as busy:
        port = int(busy.sockets[0].getsockname()[1])
        with pytest.raises(OSError):
            await server.start(replication_port=port)
    assert server.listener and not server.listener.is_serving()
    other = Server(Database(journal=Journal(path, "no")))
    await other.start(replication_port=port)
    await other.close()


@pytest.mark.parametrize(
    "args",
    [
        ["--port", "65536"],
        ["--replication-port", "6379"],
        ["--replication-port", "0"],
        ["--replication-port", "6390", "--replicaof", "127.0.0.1", "6379"],
    ],
)
async def test_cli_rejects_invalid_port_configuration(args: list[str]) -> None:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "pyredisearch",
        "--no-aof",
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        out, err = await asyncio.wait_for(process.communicate(), 5)
        assert process.returncode == 2 and not out and b"error:" in err
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()


@pytest.mark.parametrize("dedicated", [False, True])
async def test_sync_command_case_preserves_port_rules_and_cursor(dedicated: bool) -> None:
    server = Server(Database())
    data = await server.start(replication_port=0 if dedicated else None)
    history = b"mixedCaseHistory"
    server.db.replication.history = history
    wire = encode((b"pY.sYnC", history, OFFSET.pack(0)))
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.replication_port or data)
        try:
            writer.write(wire)
            assert await read_manifest(reader) == (True, history, 0, 0)
        finally:
            writer.close()
            await writer.wait_closed()
        if dedicated:
            assert (await exchange(data, wire)).startswith(b"-NOPERM")
    finally:
        await server.close()
