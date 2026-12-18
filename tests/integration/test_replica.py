import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from redis.asyncio import Redis
from redis.exceptions import ReadOnlyError, ResponseError

from pyredisearch.persistence.journal import Journal
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store


async def eventually(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(8):
        for _ in range(800):
            if condition():
                return
            await asyncio.sleep(0.01)
    raise AssertionError("state not reached")


async def test_snapshot_delta_expiry_and_reconnect(tmp_path: Path) -> None:
    primary = Server(Database(Store(), Journal(tmp_path / "log", "always")))
    follower = Server(Database())
    port = await primary.start()
    target = await follower.start()
    repl = follower.db.replication
    try:
        async with (
            Redis(host="127.0.0.1", port=port, protocol=2) as a,
            Redis(host="127.0.0.1", port=target, protocol=2) as b,
        ):
            write: Callable[..., Awaitable[object]] = a.execute_command
            read: Callable[..., Awaitable[object]] = b.execute_command
            await a.set("keep", b"before")
            await write("FT.ADD", "d1", "cơ sở")
            await read("REPLICAOF", "127.0.0.1", port)
            await eventually(lambda: repl.online)
            assert await b.get("keep") == b"before"
            assert await read("FT.SEARCH", "cơ") == [1, b"d1"]
            assert await read("FT.SEARCH", "co so", "NOACCENTS") == [1, b"d1"]
            with pytest.raises(ReadOnlyError):
                await b.set("never", b"no")
            await write("FT.ADD", "d2", "dữ liệu")
            await a.delete("d1")
            await a.set("short", "bye", px=100)
            await eventually(lambda: repl.deltas >= 3)
            assert await read("FT.SEARCH", "cơ") == [0]
            assert await read("FT.SEARCH", "dữ") == [1, b"d2"]
            await asyncio.sleep(0.15)
            assert await b.get("short") is None
            feed = next(iter(primary.db.replication.feeds))
            feed.writer.transport.abort()
            await eventually(lambda: not repl.online)
            with pytest.raises(ResponseError):
                await b.get("keep")
            await a.set("keep", "after")
            await eventually(lambda: repl.syncs >= 2)
            assert await b.get("keep") == b"after"
            assert await read("FT.SEARCH", "liệu") == [1, b"d2"]
            assert await read("FT.SEARCH", "du lieu NOT co", "NOACCENTS") == [1, b"d2"]
    finally:
        await follower.close()
        await primary.close()


async def test_runtime_role_change_refuses_nonempty_db() -> None:
    server = Server(Database())
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as r:
            await r.set("must", "stay")
            call: Callable[..., Awaitable[object]] = r.execute_command
            with pytest.raises(ResponseError):
                await call("REPLICAOF", "127.0.0.1", port)
            assert await r.get("must") == b"stay"
    finally:
        await server.close()
