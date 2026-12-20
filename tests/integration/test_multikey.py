"""Atomic string batches, transaction validation, durability and bounded reads."""

import asyncio
from pathlib import Path

import pytest
from redis.asyncio import Redis

from pyredisearch.persistence.codec import MAGIC, encode
from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import MAX_BULK, NIL, NULL_ARRAY, OK, array, bulk, integer
from pyredisearch.server.commands import Database
from pyredisearch.server.sessions import Session
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store, Value


def test_mget_single_clock_binary_duplicates_documents_and_lru() -> None:
    store = Store(clock=lambda: 0)
    store.put(b"x", Value(b"\r\n\0", until=2))
    store.put(b"", Value(b"", until=2))
    store.put(b"d", Value(b"document", True))
    store.put(b"gone", Value(b"old", until=1))
    store.take_changes()
    store.clock = iter([1]).__next__
    db = Database(store)
    actual = db.execute(Session(), (b"mGet", b"x", b"d", b"gone", b"", b"x"))
    assert actual == array([bulk(b"\r\n\0"), NIL, NIL, bulk(b""), bulk(b"\r\n\0")])
    assert [k for k, _ in store.items()] == [b"d", b"", b"x"]
    assert store.expired == 1 and not store.changes


def test_mget_rejects_oversize_before_touching_lru() -> None:
    db = Database()
    body = bytes(MAX_BULK)
    db.store.put(b"x", Value(body))
    db.store.put(b"y", Value(b"a"))
    assert db.execute(Session(), (b"MGET", b"x", b"x", b"x")).startswith(b"-ERR")
    assert db.store.root.next.key == b"x"
    assert db.execute(Session(), (b"MGET", b"x", b"x")) == array([bulk(body), bulk(body)])


def test_mset_reclaims_all_targets_before_eviction_and_keeps_last_position() -> None:
    store = Store(390, clock=lambda: 100)
    db = Database(store)
    store.put(b"a", Value(b"a"))
    store.put(b"b", Value(b"x" * 131, until=200))
    store.take_changes()
    assert db.execute(Session(), (b"MSET", b"b", b"x" * 500, b"c", b"3", b"b", b"2")) == OK
    assert list(store.items()) == [(b"a", Value(b"a")), (b"c", Value(b"3")), (b"b", Value(b"2"))]
    assert (store.evicted, store.timers) == (0, [])
    assert store.used == 390
    assert dict(store.take_changes()) == {b"c": Value(b"3"), b"b": Value(b"2")}
    assert db.execute(Session(), (b"MSET", b"d", b"4", b"e", b"5")) == OK
    assert store.evicted == 2
    assert dict(store.take_changes()) == {
        b"a": None,
        b"c": None,
        b"d": Value(b"4"),
        b"e": Value(b"5"),
    }


def test_batch_refusals_preserve_watch_index_ttl_and_lru() -> None:
    store = Store(600, clock=lambda: 5)
    db = Database(store)
    watcher, writer = Session(), Session()
    store.put(b"d", Value(b"cloud", True, 20))
    store.put(b"k", Value(b"v"))
    store.take_changes()
    before = list(store.items())
    assert db.execute(watcher, (b"WATCH", b"d", b"new")) == OK
    assert db.execute(writer, (b"MSETNX", b"new", b"1", b"d", b"2")) == integer(0)
    assert db.execute(writer, (b"MSET", b"d", b"x" * 200, b"new", b"y" * 200)).startswith(b"-OOM")
    assert db.execute(writer, (b"MSETNX", b"f", b"x" * 200, b"new", b"y" * 200)).startswith(b"-OOM")
    assert not watcher.dirty and not store.changes and not store.evicted
    assert before == list(store.items()) and store.index.search(b"cloud")[0] == 1
    assert db.execute(writer, (b"MSET", b"new", b"1", b"d", b"2")) == OK
    assert not store.index.docs and not store.timers
    assert db.execute(watcher, (b"MULTI",)) == OK
    assert db.execute(watcher, (b"EXEC",)) == NULL_ARRAY


def test_msetnx_pins_time_and_accepts_repeated_absent_key() -> None:
    db = Database(Store(clock=iter([10]).__next__))
    db.store.put(b"a", Value(b"cloud", True, 10))
    db.store.put(b"b", Value(b"v", until=10))
    db.store.take_changes()
    assert db.execute(Session(), (b"MSETNX", b"a", b"x", b"b", b"y", b"a", b"z")) == integer(1)
    assert db.store.expired == 2 and not db.store.index.docs
    assert dict(db.store.items()) == {b"a": Value(b"z"), b"b": Value(b"y")}


@pytest.mark.parametrize("cmd", [b"MSET", b"MSETNX", b"MGET"])
def test_invalid_later_key_aborts_transaction(cmd: bytes) -> None:
    db, c = Database(), Session()
    assert db.execute(c, (b"MULTI",)) == OK
    assert db.execute(c, (b"SET", b"ok", b"v")) == b"+QUEUED\r\n"
    tail: tuple[bytes, ...] = (b"x" * 1025,)
    if cmd != b"MGET":
        assert db.execute(c, (cmd, b"a", b"1", b"b")).startswith(b"-ERR wrong number")
        tail += (b"2",)
    assert db.execute(c, (cmd, b"k", b"v", *tail)).startswith(b"-ERR key too long")
    assert db.execute(c, (b"EXEC",)).startswith(b"-EXECABORT")
    assert not db.store.nodes


async def test_competing_batches_emit_one_durable_frame(tmp_path: Path) -> None:
    path = tmp_path / "db"
    server = Server(Database(journal=Journal(path, "always")))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            results = await asyncio.gather(*(client.msetnx({"a": i, "b": i}) for i in range(20)))
            assert results.count(True) == 1
            winner = str(results.index(True)).encode()
            assert await client.mget("a", "b", "missing") == [winner, winner, None]
            assert server.db.replication.offset == 1
            pair = Value(winner)
            raw = await asyncio.to_thread(path.read_bytes)
            assert raw == MAGIC + encode(((b"a", pair), (b"b", pair)))
            async with client.pipeline() as pipe:
                pipe.mset({"a": "1", "b": "2"})
                pipe.msetnx({"a": "skip", "c": "skip"})
                pipe.mget("c", "b", "a")
                assert await pipe.execute() == [True, False, [None, b"2", b"1"]]
            assert server.db.replication.offset == 2
    finally:
        await server.close()
    restored = Store()
    journal = Journal(path, "always")
    await journal.start(restored)
    try:
        assert dict(restored.items()) == {b"a": Value(b"1"), b"b": Value(b"2")}
    finally:
        await journal.close()
