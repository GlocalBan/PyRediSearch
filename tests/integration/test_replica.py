import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from redis.asyncio import Redis
from redis.exceptions import MasterDownError, ReadOnlyError, ResponseError

from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import encode
from pyredisearch.server import replication
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store, Value


async def eventually(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(8):
        for _ in range(800):
            if condition():
                return
            await asyncio.sleep(0.01)
    raise AssertionError("state not reached")


@pytest.mark.parametrize("dedicated", [False, True])
async def test_snapshot_delta_expiry_and_reconnect(tmp_path: Path, dedicated: bool) -> None:
    primary = Server(Database(Store(), Journal(tmp_path / "log", "always")))
    follower = Server(Database())
    port = await primary.start(replication_port=0 if dedicated else None)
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
            await read("REPLICAOF", "127.0.0.1", primary.replication_port or port)
            await eventually(lambda: repl.online)
            assert await b.get("keep") == b"before"
            assert await read("FT.SEARCH", "cơ") == [1, b"d1"]
            assert await read("FT.SEARCH", "co so", "NOACCENTS") == [1, b"d1"]
            with pytest.raises(ReadOnlyError):
                await b.set("never", b"no")
            for cmd in ("GETDEL", "GETEX"):
                with pytest.raises(ReadOnlyError):
                    await read(cmd, "keep")
            for cmd in ("MSET", "MSETNX"):
                with pytest.raises(ReadOnlyError):
                    await read(cmd, "left", "1", "right", "2")
            offset = repl.offset
            assert await a.msetnx({"left": "1", "right": "2"})
            assert not await a.msetnx({"left": "3", "untouched": "4"})
            await eventually(lambda: repl.offset == offset + 1)
            assert await b.mget("left", "right", "untouched", "d1") == [b"1", b"2", None, None]
            assert await a.mset({"left": "5", "right": "6"})
            await eventually(lambda: repl.offset == offset + 2)
            assert await b.mget("right", "left") == [b"6", b"5"]
            for command in ("INCR", "DECR", "INCRBY", "DECRBY"):
                args = ("n", "3") if command.endswith("BY") else ("n",)
                with pytest.raises(ReadOnlyError):
                    await read(command, *args)
            assert await a.set("n", "10", ex=60)
            assert await a.incrby("n", 2) == 12
            await eventually(lambda: repl.offset == primary.db.replication.offset)
            assert await b.get("n") == b"12"
            assert await read("PEXPIRETIME", "n") == await write("PEXPIRETIME", "n")
            await a.set("once", "v")
            assert await a.getdel("once") == b"v"
            assert await a.getex("keep", ex=60) == b"before"
            await eventually(lambda: repl.offset == primary.db.replication.offset)
            assert await b.get("once") is None
            assert await read("PEXPIRETIME", "keep") == await write("PEXPIRETIME", "keep")
            await write("FT.ADD", "d2", "dữ liệu")
            await a.delete("d1")
            await a.set("short", "bye", px=100)
            await eventually(lambda: repl.offset == primary.db.replication.offset)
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
            await eventually(lambda: repl.online)
            assert repl.syncs == 1
            assert repl.partials == 1
            assert repl.offset == primary.db.replication.offset
            info = await b.info()
            assert info["replica_partial_syncs"] == 1
            assert info["replication_offset"] == repl.offset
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


async def test_resume_boundary_and_fallback(monkeypatch: pytest.MonkeyPatch) -> None:

    monkeypatch.setattr(replication, "MAX_HISTORY_FRAMES", 2)
    primary, follower = Server(Database()), Server(Database())
    port = await primary.start()
    await follower.start()
    link, source = follower.db.replication, primary.db.replication
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            await client.set("k", "baseline")
            assert source.backlog_bytes == 0
            link.follow("127.0.0.1", port)
            await eventually(lambda: link.online)
            for missed in [0, 1, 2, 3]:
                original = follower.db.store
                next(iter(source.feeds)).writer.transport.abort()
                await eventually(lambda: not link.online)
                for i in range(missed):
                    async with client.pipeline() as pipe:
                        pipe.set("k", str(i))
                        pipe.set("k2", str(i))
                        await pipe.execute()
                await eventually(lambda: link.online)
                assert (follower.db.store is original) == (missed <= 2)
                assert dict(follower.db.store.items()) == dict(primary.db.store.items())
                assert link.offset == source.offset
            assert link.syncs == 2 and link.partials == 3
            assert len(source.backlog) == 2
            assert source.backlog_bytes == sum(map(len, source.backlog))
            info = await client.info()
            assert info["replication_backlog_bytes"] == source.backlog_bytes
            assert info["replication_backlog_frames"] == 2
    finally:
        await follower.close()
        await primary.close()


async def test_primary_restart_forces_new_snapshot() -> None:
    primary, replica = Server(Database()), Server(Database())
    port = await primary.start()
    await replica.start()
    link = replica.db.replication
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            await client.set("obsolete", "v")
            link.follow("127.0.0.1", port)
            await eventually(lambda: link.online)
            history = link.history
        await primary.close()
        await eventually(lambda: not link.online)
        primary = Server(Database())
        await primary.start(port=port)
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            await client.set("new", "v")
            await eventually(lambda: link.online)
            assert link.history != history and link.syncs == 2
            assert link.partials == 0
            assert dict(replica.db.store.items()) == dict(primary.db.store.items())
    finally:
        await replica.close()
        await primary.close()


async def test_malformed_cursor_cannot_start_a_feed() -> None:
    server = Server(Database())
    port = await server.start()
    try:
        for cursor in ((b"",), (b"wrong", bytes(8)), (bytes(16), b"1")):
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            try:
                writer.write(encode((b"PY.SYNC", *cursor)))
                assert await reader.readline() == b"-ERR invalid replication cursor\r\n"
                assert not server.db.replication.feeds
                assert not server.db.replication.history
            finally:
                writer.close()
                await writer.wait_closed()
    finally:
        await server.close()


async def test_deltas_during_snapshot_follow_the_cut_exactly_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    primary, replica = Server(Database()), Server(Database())
    for i in range(150):
        primary.db.store.put(str(i).encode(), Value(b"before"), replay=True)
    port = await primary.start()
    target = await replica.start()
    link = replica.db.replication
    paused, release = asyncio.Event(), asyncio.Event()
    original = replication.Feed.drain

    async def pause(feed: replication.Feed) -> None:
        if not paused.is_set():
            paused.set()
            await release.wait()
        await original(feed)

    monkeypatch.setattr(replication.Feed, "drain", pause)
    try:
        async with (
            asyncio.timeout(6),
            Redis(host="127.0.0.1", port=port, protocol=2) as writer,
            Redis(host="127.0.0.1", port=target, protocol=2) as reader,
        ):
            link.follow("127.0.0.1", port)
            await paused.wait()
            with pytest.raises(ResponseError, match="synchronization required"):
                await reader.get("0")
            async with writer.pipeline() as pipe:
                pipe.delete("149")
                pipe.set("0", "new")
                assert await pipe.execute() == [1, True]
            await writer.set("after", "cut")
            release.set()
            await eventually(lambda: link.online and link.offset == 2)
            assert link.syncs == 1 and link.deltas == 2
            assert dict(replica.db.store.items()) == dict(primary.db.store.items())
            assert await reader.get("0") == b"new"
            assert await reader.get("149") is None
    finally:
        release.set()
        await replica.close()
        await primary.close()


async def test_replica_keeps_last_valid_image_until_primary_fits_again() -> None:
    primary = Server(Database())
    follower = Server(Database(Store(480)))
    port = await primary.start()
    target = await follower.start()
    repl = follower.db.replication
    try:
        async with (
            Redis(host="127.0.0.1", port=port, protocol=2) as upstream,
            Redis(host="127.0.0.1", port=target, protocol=2) as downstream,
        ):
            write: Callable[..., Awaitable[object]] = upstream.execute_command
            read: Callable[..., Awaitable[object]] = downstream.execute_command
            await write("FT.ADD", "d", "mây")
            repl.follow("127.0.0.1", port)
            await eventually(lambda: repl.online)
            assert await read("FT.SEARCH", "mây") == [1, b"d"]
            old_store = follower.db.store
            await write("FT.ADD", "d", "one two three")
            await eventually(lambda: not repl.online and not repl.history)
            assert old_store is follower.db.store and old_store.used <= old_store.budget
            assert old_store.index.search("mây".encode())[0] == 1
            with pytest.raises(MasterDownError, match="synchronization required"):
                await read("FT.SEARCH", "mây")
            await write("FT.ADD", "d", "điện")
            await eventually(lambda: repl.online and repl.syncs == 2)
            assert await read("FT.SEARCH", "mây") == [0]
            assert await read("FT.SUGGEST", "di", "NOACCENTS") == ["điện".encode()]
            assert follower.db.store.used == primary.db.store.used
    finally:
        await follower.close()
        await primary.close()


async def test_search_budget_belongs_to_the_replica_across_full_sync() -> None:
    primary = Server(Database())
    follower = Server(Database(max_search_work=1))
    port = await primary.start()
    target = await follower.start()
    try:
        async with (
            Redis(host="127.0.0.1", port=port, protocol=2) as a,
            Redis(host="127.0.0.1", port=target, protocol=2) as b,
        ):
            write: Callable[..., Awaitable[object]] = a.execute_command
            read: Callable[..., Awaitable[object]] = b.execute_command
            for key in ("a", "b"):
                await write("FT.ADD", key, f"base {key}")
            await read("REPLICAOF", "127.0.0.1", port)
            await eventually(lambda: follower.db.replication.online)
            assert await write("FT.SEARCH", "base") == [2, b"a", b"b"]
            with pytest.raises(ResponseError, match="work limit"):
                await read("FT.SEARCH", "base")
            assert await read("FT.SEARCH", "b") == [1, b"b"]
            assert (await a.info())["search_limit_rejections"] == 0
            assert (await b.info())["search_limit_rejections"] == 1
    finally:
        await follower.close()
        await primary.close()
