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
                    assert await call("FT.SUGGEST", "no", "NOACCENTS") == ["nội".encode()]
                    await call("BGREWRITEAOF")
                    now += 1001
                assert await call("FT.SEARCH", "hà") == [1, b"y"]
                assert await call("FT.SEARCH", "nội") == [0]
                assert await call("FT.SEARCH", "ha", "NOACCENTS") == [1, b"y"]
                assert await call("FT.SEARCH", "noi", "NOACCENTS") == [0]
                assert await call("FT.SUGGEST", "no", "NOACCENTS") == []
                assert await call("FT.SUGGEST", "ha", "NOACCENTS") == ["hà".encode()]
                assert await call("FT.SUGGEST", "g") == [b"giang"]
                if round_no:
                    assert await call("FT.DEL", "y") == 1
                    assert await call("FT.SEARCH", "ha", "NOACCENTS") == [0]
                    assert await call("FT.SUGGEST", "g") == []
                    assert await call("FT.SUGGEST", "ha", "NOACCENTS") == []
        finally:
            await server.close()


async def test_noaccents_options_and_isolation() -> None:
    server = Server(Database())
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as r:
            call: Callable[..., Awaitable[object]] = r.execute_command
            await call("FT.ADD", b"\xff", "ĐIỆN đám mây")
            await call("FT.ADD", b"b", "máy điện")
            assert await call("FT.SEARCH", "dien") == [0]
            assert await call("FT.SEARCH", "dien NOT may", "noaccents") == [0]
            assert await call("FT.SEARCH", "dien dam", "NOACCENTS") == [1, b"\xff"]
            exact = await call("FT.SEARCH", "điện", "WITHSCORES", "LIMIT", 1, 1)
            for flags in (("NOACCENTS", "WITHSCORES"), ("WITHSCORES", "NOACCENTS")):
                assert await call("FT.SEARCH", "dien", *flags, "LIMIT", 1, 1) == exact
            for invalid in (
                ("NOACCENTS", "noaccents"),
                ("WITHSCORES", "WITHSCORES"),
                ("LIMIT", 0, 1, "NOACCENTS"),
                ("NOACCENTS", "bogus"),
            ):
                with pytest.raises(ResponseError, match="syntax"):
                    await call("FT.SEARCH", "dien", *invalid)
            assert await call("FT.SEARCH", "dieN") == [0]
            assert await call("FT.SUGGEST", "di") == []
            assert await call("FT.SUGGEST", "di", "noaccents") == ["điện".encode()]
            assert await call("FT.SUGGEST", "ma", "NOACCENTS", 1) == ["máy".encode()]
            assert await call("FT.SUGGEST", "m", 2) == ["máy".encode(), "mây".encode()]
            for options in (
                ("NOACCENTS", "NOACCENTS"),
                ("NOACCENTS", 0),
                ("NOACCENTS", 101),
                (1, "NOACCENTS"),
                ("bogus", 1),
            ):
                with pytest.raises(ResponseError):
                    await call("FT.SUGGEST", "ma", *options)
    finally:
        await server.close()


async def test_work_limit_is_shared_by_exec_and_resets_for_next_request() -> None:
    server = Server(Database(max_search_work=2))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as r:
            call: Callable[..., Awaitable[object]] = r.execute_command
            for key in ("a", "b", "c"):
                await call("FT.ADD", key, f"base {key}")
            with pytest.raises(ResponseError, match="search work limit exceeded"):
                await call("FT.SEARCH", "base", "LIMIT", 0, 1)
            assert await call("FT.SEARCH", "a") == [1, b"a"]
            async with r.pipeline() as pipe:
                for term in ("a", "b", "c"):
                    pipe.execute_command("FT.SEARCH", term)
                pipe.set("after", "ok")
                replies = await pipe.execute(raise_on_error=False)
                assert replies[:2] == [[1, b"a"], [1, b"b"]]
                assert isinstance(replies[2], ResponseError) and "work limit" in str(replies[2])
                assert replies[3] is True
            assert await r.get("after") == b"ok" and await call("PING")
            assert await call("FT.SEARCH", "c") == [1, b"c"]
            with pytest.raises(ResponseError, match="invalid search"):
                await call("FT.SEARCH", "(")
            info = await r.info()
            assert info["max_search_work"] == info["search_limit_rejections"] == 2
    finally:
        await server.close()


async def test_count_only_respects_expiry_and_transaction_changes() -> None:
    now = 50
    server = Server(Database(Store(clock=lambda: now), max_search_work=1))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as r:
            call: Callable[..., Awaitable[object]] = r.execute_command
            await call("FT.ADD", "x", "dữ liệu", "PX", 100)
            await call("FT.ADD", "y", "dữ liệu")
            count = ("FT.SEARCH", "du", "NOACCENTS", "WITHSCORES", "LIMIT", 0, 0)
            assert await call(*count) == [2]
            with pytest.raises(ResponseError, match="search work limit"):
                await call("FT.SEARCH", "du", "NOACCENTS")
            now = 150
            assert await call(*count) == [1]
            async with r.pipeline() as pipe:
                pipe.execute_command(*count)
                pipe.set("y", "plain")
                pipe.execute_command(*count)
                assert await pipe.execute() == [[1], True, [0]]
            assert not server.db.store.index.docs
    finally:
        await server.close()
