"""Redis integer semantics at TTL, transaction, memory, and restart boundaries."""

import asyncio
from pathlib import Path

import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import NULL_ARRAY, OK, integer
from pyredisearch.server.commands import Database
from pyredisearch.server.sessions import Session
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store, Value

MIN = -(1 << 63)
MAX = (1 << 63) - 1


@pytest.mark.parametrize(
    "bad",
    [
        b"",
        b"-0",
        b"01",
        b"-01",
        b"+1",
        b"1 ",
        b" 1",
        b"1.0",
        b"\x00",
        b"9" * 100,
        str(MAX + 1).encode(),
        str(MIN - 1).encode(),
    ],
)
def test_invalid_counter_or_operand_leaves_no_effects(bad: bytes) -> None:
    db = Database()
    watcher, client = Session(), Session()
    db.store.put(b"n", Value(bad), replay=True)
    db.store.put(b"last", Value(b"7"), replay=True)
    assert db.execute(watcher, (b"WATCH", b"n", b"missing")) == OK
    error = b"-ERR value is not an integer or out of range\r\n"
    assert db.execute(client, (b"INCR", b"n")) == error
    assert db.execute(client, (b"DECRBY", b"missing", bad)) == error
    assert not db.store.changes and not watcher.dirty
    assert list(db.store.items()) == [(b"n", Value(bad)), (b"last", Value(b"7"))]


@pytest.mark.parametrize(
    ("initial", "command", "amount"),
    [
        (MAX, b"INCR", ()),
        (MIN, b"DECR", ()),
        (MAX, b"INCRBY", (b"2",)),
        (MIN, b"DECRBY", (b"2",)),
        (MAX, b"DECRBY", (b"-1",)),
        (-1, b"DECRBY", (str(MIN).encode(),)),
    ],
)
def test_overflow_preserves_value_and_expiration(
    initial: int, command: bytes, amount: tuple[bytes, ...]
) -> None:
    db = Database(Store(clock=lambda: 100))
    value = Value(str(initial).encode(), until=200)
    db.store.put(b"k", value, replay=True)
    assert b"overflow" in db.execute(Session(), (command, b"k", *amount))
    assert db.store.get(b"k") == value and not db.store.changes


def test_counter_pins_ttl_and_handles_eviction_and_watch() -> None:
    db = Database(Store(260, clock=lambda: 5))
    watcher, client = Session(), Session()
    db.store.put(b"n", Value(b"9", until=10), replay=True)
    db.store.put(b"v", Value(b"v", until=6), replay=True)
    assert db.execute(watcher, (b"WATCH", b"n")) == OK
    db.store.clock = iter([5]).__next__
    assert db.execute(client, (b"INCR", b"n")) == integer(10)
    assert db.store.evicted == 1 and not db.store.expired
    assert dict(db.store.take_changes()) == {b"n": Value(b"10", until=10), b"v": None}
    db.store.clock = lambda: 10
    assert db.execute(watcher, (b"MULTI",)) == OK
    assert db.execute(watcher, (b"EXEC",)) == NULL_ARRAY
    assert db.execute(client, (b"DECRBY", b"n", b"-3")) == integer(3)
    assert db.store.get(b"n") == Value(b"3")


def test_counter_type_and_memory_failures_preserve_state() -> None:
    db = Database(Store(130))
    db.store.put(b"x", Value(b"9"), replay=True)
    assert db.execute(Session(), (b"INCR", b"x")).startswith(b"-OOM")
    assert db.store.get(b"x") == Value(b"9") and not db.store.changes
    db = Database()
    db.store.put(b"x", Value(b"42", True), replay=True)
    assert db.execute(Session(), (b"DECR", b"x")).startswith(b"-WRONGTYPE")
    assert db.store.index.search(b"42")[0] == 1 and not db.store.changes


async def test_concurrent_counters_and_transaction_restart(tmp_path: Path) -> None:
    path = tmp_path / "log"
    db = Database(journal=Journal(path, "always"))
    server = Server(db)
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:

            async def increment() -> list[int]:
                async with client.pipeline(transaction=False) as pipe:
                    for _ in range(25):
                        pipe.incr("n")
                    return list(await pipe.execute())

            results = await asyncio.gather(*(increment() for _ in range(20)))
            assert sorted(i for batch in results for i in batch) == list(range(1, 501))
            assert db.replication.offset == 500
            assert await client.pexpire("n", 60000)
            old = db.store.get(b"n")
            assert old and old.until
            async with client.pipeline() as pipe:
                pipe.decrby("n", 4)
                pipe.incrby("n", MAX)
                pipe.incrby("n", -1)
                pipe.get("n")
                replies = await pipe.execute(raise_on_error=False)
                assert replies[0] == 496 and isinstance(replies[1], ResponseError)
                assert replies[2:] == [495, b"495"]
            assert db.replication.offset == 502
    finally:
        await server.close()
    journal, restored = Journal(path, "always"), Store()
    await journal.start(restored)
    try:
        assert restored.get(b"n") == Value(b"495", until=old.until)
    finally:
        await journal.close()
