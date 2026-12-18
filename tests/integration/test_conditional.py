import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import NIL, NULL_ARRAY, OK, bulk
from pyredisearch.server.commands import Database
from pyredisearch.server.sessions import Session
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store, Value


def test_failed_condition_does_not_touch_lru_watch_or_effects() -> None:
    db = Database(Store(260, clock=lambda: 20))
    watcher, writer = Session(), Session()
    assert db.execute(writer, (b"SET", b"a", b"1")) == OK
    assert db.execute(writer, (b"SET", b"b", b"2")) == OK
    db.store.take_changes()
    assert db.execute(watcher, (b"WATCH", b"a")) == OK
    assert db.execute(writer, (b"SET", b"a", b"3", b"NX")) == NIL
    assert db.execute(writer, (b"SET", b"a", b"3", b"get", b"nx")) == bulk(b"1")
    assert db.execute(writer, (b"SET", b"c", b"3", b"XX")) == NIL
    assert not db.store.take_changes() and not watcher.dirty
    assert db.execute(watcher, (b"MULTI",)) == OK
    assert db.execute(writer, (b"SET", b"c", b"3", b"NX")) == OK
    assert db.execute(watcher, (b"EXEC",)) == NULL_ARRAY
    assert db.store.get(b"a") is None and db.store.evicted == 1


@pytest.mark.parametrize(
    "options",
    [
        (b"NX", b"XX"),
        (b"NX", b"NX"),
        (b"GET", b"GET"),
        (b"KEEPTTL", b"EX", b"1"),
        (b"PX", b"1", b"EXAT", b"2"),
        (b"EX",),
        (b"NX", b"EX", b"0"),
        (b"GET", b"PXAT", b"-1"),
        (b"EXAT", b"9223372036854776"),
        (b"invalid",),
    ],
)
def test_invalid_set_is_rejected_even_when_condition_would_fail(options: tuple[bytes, ...]) -> None:
    db = Database(Store(clock=lambda: 10))
    original = Value(b"before", until=100)
    db.store.put(b"k", original, replay=True)
    assert db.execute(Session(), (b"SET", b"k", b"after", *options)).startswith(b"-ERR")
    assert db.store.get(b"k") == original and not db.store.take_changes()


async def test_conditional_set_replay_and_absolute_deadlines(tmp_path: Path) -> None:
    now = 1_700_000_000_000

    def clock() -> int:
        return now

    path = tmp_path / "data.aof"
    for stage in range(2):
        journal = Journal(path, "always")
        server = Server(Database(Store(clock=clock), journal))
        port = await server.start()
        try:
            async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
                call: Callable[..., Awaitable[object]] = client.execute_command
                if not stage:
                    assert await client.set("key", b"\xff", px=100, nx=True)
                    now += 20
                    before = journal.end
                    assert await client.set("key", "fail", nx=True, get=True) == b"\xff"
                    assert await client.set("absent", "fail", xx=True) is None
                    assert before == journal.end and server.db.replication.offset == 1
                    assert (
                        await client.set("key", "new", xx=True, get=True, keepttl=True) == b"\xff"
                    )
                    assert await client.set("abs", "value", exat=1_700_000_004)
                    assert await client.set("abs", "past", pxat=now, get=True) == b"value"
                    assert await client.set("late", "ok", exat=1_700_000_004, nx=True)
                    await call("FT.ADD", "doc", "Hà Nội", "PX", 90)
                    with pytest.raises(ResponseError, match="WRONGTYPE"):
                        await client.set("doc", "new", get=True, nx=True)
                    assert await call("FT.SEARCH", "nội") == [1, b"doc"]
                    assert await client.set("doc", "new", xx=True, keepttl=True)
                assert await client.get("key") == b"new"
                assert await client.pttl("key") == 80
                assert await client.pttl("doc") == 90
                assert await client.pttl("late") == 3980
                assert await client.get("abs") is None
                assert await call("FT.SEARCH", "nội") == [0]
                if stage:
                    now += 80
                    assert await client.set("key", "fresh", nx=True, get=True) is None
                    assert await client.get("key") == b"fresh"
                    assert await client.ttl("key") == -1
        finally:
            await server.close()


async def test_concurrent_set_nx_has_one_winner_and_one_replication_frame() -> None:
    server = Server(Database())
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            attempts = [client.set("one", str(i), nx=True) for i in range(24)]
            results = await asyncio.gather(*attempts)
            assert results.count(True) == 1 and results.count(None) == 23
            assert await client.get("one") == str(results.index(True)).encode()
            assert server.db.replication.offset == 1
            async with client.pipeline() as pipe:
                pipe.set("one", "skipped", nx=True)
                pipe.set("one", "new", xx=True)
                pipe.get("one")
                assert await pipe.execute() == [None, True, b"new"]
            assert server.db.replication.offset == 2
    finally:
        await server.close()
