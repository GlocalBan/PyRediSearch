from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from pyredisearch.persistence.journal import Journal
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store


async def test_index_after_restart(tmp_path: Path) -> None:
    now = 1_700_000_000_000

    def clock() -> int:
        return now

    for round_no in range(2):
        server = Server(Database(Store(clock=clock), Journal(tmp_path / "log", "always")))
        port = await server.start()
        try:
            async with Redis(host="127.0.0.1", port=port, protocol=2) as r:
                call: Callable[..., Awaitable[object]] = r.execute_command
                if not round_no:
                    await call("FT.ADD", "x", "Hà Nội", "EX", 1)
                    await call("FT.ADD", "y", "Hà Giang")
                    assert await call("FT.SEARCH", "hà") == [2, b"x", b"y"]
                    with pytest.raises(ResponseError, match="WRONGTYPE"):
                        await r.get("x")
                    with pytest.raises(ResponseError):
                        await call("FT.ADD", "y", b"\xff")
                    await call("BGREWRITEAOF")
                    now += 1001
                assert await call("FT.SEARCH", "hà") == [1, b"y"]
                assert await call("FT.SEARCH", "nội") == [0]
                assert await call("FT.SUGGEST", "g") == [b"giang"]
                if round_no:
                    assert await call("FT.DEL", "y") == 1
                    assert await call("FT.SUGGEST", "g") == []
        finally:
            await server.close()
