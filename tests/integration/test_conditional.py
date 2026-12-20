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
                    for request in (("GETEX", "doc", "PERSIST"), ("GETDEL", "doc")):
                        with pytest.raises(ResponseError, match="WRONGTYPE"):
                            await call(*request)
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


def test_expiry_options_compare_absolute_deadlines_without_side_effects() -> None:
    now = 1_700_000_000_000
    db = Database(Store(clock=lambda: now))
    user, watcher = Session(), Session()

    def call(*parts: bytes) -> bytes:
        return db.execute(user, parts)

    assert call(b"SET", b"k", b"v") == OK
    assert call(b"EXPIRETIME", b"k") == b":-1\r\n"
    assert call(b"PEXPIRETIME", b"absent") == b":-2\r\n"
    assert call(b"EXPIRE", b"k", b"20", b"GT") == b":0\r\n"
    assert call(b"PEXPIRE", b"k", b"50", b"XX") == b":0\r\n"
    assert call(b"PEXPIRE", b"k", b"1500", b"lt") == b":1\r\n"
    assert call(b"EXPIRETIME", b"k") == b":1700000002\r\n"
    assert call(b"PEXPIRETIME", b"k") == b":1700000001500\r\n"
    assert db.execute(watcher, (b"WATCH", b"k")) == OK
    db.store.take_changes()
    now += 500
    for cond in (b"NX", b"GT", b"LT"):
        assert call(b"EXPIRE", b"k", b"1", cond) == b":0\r\n"
    assert call(b"EXPIRE", b"k", b"-1", b"GT") == b":0\r\n"
    assert call(b"EXPIRE", b"k", b"1", b"unknown").startswith(b"-ERR")
    assert call(b"EXPIRE", b"absent", b"1", b"bad").startswith(b"-ERR")
    assert call(b"EXPIREAT", b"k", b"9223372036854776").startswith(b"-ERR")
    assert not watcher.dirty and not db.store.take_changes()
    assert call(b"EXPIREAT", b"k", b"1700000002", b"GT") == b":1\r\n"
    assert watcher.dirty and call(b"PTTL", b"k") == b":1500\r\n"
    assert call(b"PEXPIREAT", b"k", b"1700000000500", b"LT") == b":1\r\n"
    assert db.store.take_changes() == ((b"k", None),)
    assert call(b"PEXPIRETIME", b"k") == b":-2\r\n"
    assert call(b"PERSIST", b"k") == b":0\r\n"


async def test_persist_clears_old_timers_and_survives_replay(tmp_path: Path) -> None:
    now = 1_700_000_000_000

    def clock() -> int:
        return now

    path = tmp_path / "data.aof"
    for stage in range(2):
        log = Journal(path, "always")
        server = Server(Database(Store(clock=clock), log))
        port = await server.start()
        try:
            async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
                call: Callable[..., Awaitable[object]] = client.execute_command
                if not stage:
                    await call("FT.ADD", "doc", "Hà Nội")
                    assert await client.expire("doc", 1, nx=True)
                    assert await client.pexpire("doc", 2500, gt=True)
                    assert await client.pexpireat("doc", now + 100, xx=True)
                    assert await call("PEXPIRETIME", "doc") == now + 100
                    assert await client.persist("doc")
                    assert not server.db.store.timed and not server.db.store.timers
                    end = log.end
                    assert not await client.persist("doc")
                    assert log.end == end
                    now += 5000
                assert await client.ttl("doc") == -1
                assert await call("PEXPIRETIME", "doc") == -1
                assert await call("FT.SEARCH", "ha noi", "NOACCENTS") == [1, b"doc"]
        finally:
            await server.close()


@pytest.mark.parametrize(
    ("options", "after"),
    [
        ((b"GETDEL", b"k"), None),
        ((b"GETEX", b"k", b"persist"), Value(b"v")),
        ((b"GETEX", b"k", b"px", b"20"), Value(b"v", until=120)),
        ((b"GETEX", b"k", b"EX", b"1"), Value(b"v", until=1100)),
        ((b"GETEX", b"k", b"EXAT", b"1"), Value(b"v", until=1000)),
        ((b"GETEX", b"k", b"PXAT", b"100"), None),
    ],
)
def test_get_and_mutate_uses_one_instant(options: tuple[bytes, ...], after: Value | None) -> None:
    ticks = iter(range(100, 110))
    db = Database(Store(clock=lambda: next(ticks)))
    db.store.put(b"k", Value(b"v", until=101), replay=True)
    assert db.execute(Session(), options) == bulk(b"v")
    assert db.store.take_changes() == ((b"k", after),)
    assert db.store.get(b"k") == after


def test_getex_invalid_and_read_only_forms_leave_no_effect() -> None:
    db = Database(Store(clock=lambda: 10))
    watcher, writer = Session(), Session()
    db.store.put(b"k", Value(b""), replay=True)
    assert db.execute(watcher, (b"WATCH", b"k")) == OK
    for options in ((b"EX",), (b"PX", b"0"), (b"EXAT", b"-1"), (b"PERSIST", b"1"), (b"NX",)):
        for key in (b"k", b"missing"):
            assert db.execute(writer, (b"GETEX", key, *options)).startswith(b"-ERR")
    for valid in ((), (b"PERSIST",)):
        assert db.execute(writer, (b"GETEX", b"k", *valid)) == bulk(b"")
    for cmd in (b"GETEX", b"GETDEL"):
        assert db.execute(writer, (cmd, b"missing")) == NIL
    assert not db.store.take_changes() and not watcher.dirty
    assert db.execute(writer, (b"GETDEL", b"k")) == bulk(b"")
    assert watcher.dirty


async def test_getex_getdel_transaction_and_replay(tmp_path: Path) -> None:
    now = 100

    def clock() -> int:
        return now

    for restart in (False, True):
        server = Server(Database(Store(clock=clock), Journal(tmp_path / "db", "always")))
        port = await server.start()
        try:
            async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
                if not restart:
                    await client.set("k", b"\xff")
                    await client.set("once", b"value")
                    async with client.pipeline() as pipe:
                        pipe.getex("k", px=40)
                        pipe.getdel("once")
                        pipe.getdel("once")
                        assert await pipe.execute() == [b"\xff", b"value", None]
                    assert server.db.replication.offset == 3
                    now += 10
                assert await client.get("k") == b"\xff"
                assert await client.pttl("k") == 30
                assert await client.get("once") is None
        finally:
            await server.close()


@pytest.mark.parametrize(
    ("request_args", "reply", "expected"),
    [
        (
            (b"SET", b"k", b"new", b"XX", b"GET", b"PX", b"20"),
            bulk(b"old"),
            Value(b"new", until=120),
        ),
        ((b"SET", b"k", b"new", b"KEEPTTL"), OK, Value(b"new", until=101)),
        ((b"PEXPIRE", b"k", b"20", b"GT"), b":1\r\n", Value(b"old", until=120)),
        ((b"PEXPIRE", b"k", b"20"), b":1\r\n", Value(b"old", until=120)),
        ((b"PTTL", b"k"), b":1\r\n", None),
    ],
)
def test_ttl_conditions_and_writes_share_one_instant(
    request_args: tuple[bytes, ...], reply: bytes, expected: Value | None
) -> None:
    ticks = iter(range(100, 110))
    db = Database(Store(clock=lambda: next(ticks)))
    db.store.put(b"k", Value(b"old", until=101), replay=True)
    assert db.execute(Session(), request_args) == reply
    assert db.store.take_changes() == (((b"k", expected),) if expected else ())


@pytest.mark.parametrize("cmd", [b"EXISTS", b"DEL"])
def test_multi_key_expiry_uses_one_instant(cmd: bytes) -> None:
    ticks = iter(range(100, 110))
    db = Database(Store(clock=lambda: next(ticks)))
    for key in (b"a", b"b"):
        db.store.put(key, Value(b"v", until=101), replay=True)
    assert db.execute(Session(), (cmd, b"a", b"b")) == b":2\r\n"


def test_watch_samples_all_keys_at_registration() -> None:
    ticks = iter(range(100, 110))
    db = Database(Store(clock=lambda: next(ticks)))
    client = Session()
    for key in (b"a", b"b"):
        db.store.put(key, Value(b"v", until=101), replay=True)
    assert db.execute(client, (b"WATCH", b"a", b"b")) == OK
    assert db.store.expired == 0
    assert db.execute(client, (b"MULTI",)) == OK
    db.execute(client, (b"SET", b"side", b"v"))
    assert db.execute(client, (b"EXEC",)) == NULL_ARRAY
    assert not db.store.take_changes() and not db.sessions.watches
    assert db.execute(client, (b"SET", b"k", b"v", b"PX", b"1")) == OK
    assert db.store.nodes[b"k"].value.until == 103


def test_exec_checks_watch_and_runs_commands_at_one_instant() -> None:
    ticks = iter(range(100, 120))
    db = Database(Store(clock=lambda: next(ticks)))
    client = Session()
    db.store.put(b"k", Value(b"v", until=102), replay=True)
    db.store.put(b"d", Value(b"day", True, 102), replay=True)
    assert db.execute(client, (b"WATCH", b"k")) == OK
    assert db.execute(client, (b"MULTI",)) == OK
    for action in (
        (b"GET", b"k"),
        (b"DBSIZE",),
        (b"FT.SEARCH", b"day"),
        (b"SET", b"k", b"w", b"XX", b"PX", b"5"),
        (b"PTTL", b"k"),
    ):
        assert db.execute(client, action) == b"+QUEUED\r\n"
    assert db.execute(client, (b"EXEC",)) == (
        b"*5\r\n$1\r\nv\r\n:2\r\n*2\r\n:1\r\n$1\r\nd\r\n+OK\r\n:5\r\n"
    )
    assert db.store.take_changes() == ((b"k", Value(b"w", until=106)),)
    assert db.execute(client, (b"PTTL", b"k")) == b":4\r\n"
    assert db.execute(client, (b"DBSIZE",)) == b":1\r\n"


def test_ft_del_at_expiry_boundary_records_deletion() -> None:
    ticks = iter(range(100, 110))
    db = Database(Store(clock=lambda: next(ticks)))
    db.store.put(b"d", Value(b"day", True, 101), replay=True)
    assert db.execute(Session(), (b"FT.DEL", b"d")) == b":1\r\n"
    assert db.store.take_changes() == ((b"d", None),)
    assert not db.store.expired


@pytest.mark.parametrize(
    ("command", "budget", "expected"),
    [
        ((b"SET", b"k", b"1", b"NX", b"PX", b"10"), 260, Value(b"1", until=110)),
        ((b"FT.ADD", b"k", b"x", b"PX", b"10"), 372, Value(b"x", True, 110)),
    ],
)
def test_expiry_and_lru_admission_use_the_same_clock(
    command: tuple[bytes, ...], budget: int, expected: Value
) -> None:
    store = Store(budget, clock=iter([100, 101]).__next__)
    db = Database(store)
    store.put(b"a", Value(b"1"), replay=True)
    store.put(b"b", Value(b"2", until=101), replay=True)
    assert db.execute(Session(), command) == OK
    assert dict(store.take_changes()) == {b"a": None, b"k": expected}
    assert store.evicted == 1 and store.expired == 0
    assert store.get(b"b") is None and store.expired == 1


@pytest.mark.parametrize(
    "request_args",
    [
        (b"EXPIRE", b"k", b"-0"),
        (b"PEXPIRE", b"k", b"00"),
        (b"EXPIREAT", b"k", b"01"),
        (b"PEXPIREAT", b"k", b"-01"),
        (b"SET", b"k", b"overwrite", b"EX", b"01"),
        (b"GETEX", b"k", b"PXAT", b"01"),
        (b"FT.ADD", b"k", b"text", b"EX", b"01"),
    ],
)
def test_noncanonical_expiry_never_mutates_a_key(request_args: tuple[bytes, ...]) -> None:
    db = Database(Store(clock=lambda: 1000))
    writer, watcher = Session(), Session()
    original = Value(b"original", until=5000)
    db.store.put(b"k", original)
    db.store.take_changes()
    assert db.execute(watcher, (b"WATCH", b"k")) == OK
    assert db.execute(writer, request_args).startswith(b"-ERR")
    assert db.store.get(b"k") == original
    assert not db.store.changes and not watcher.dirty


@pytest.mark.parametrize("command", [b"EXPIRE", b"PEXPIRE", b"EXPIREAT", b"PEXPIREAT"])
def test_combined_expiry_options_validate_before_state_changes(command: bytes) -> None:
    db = Database(Store(clock=lambda: 1))
    writer, watcher = Session(), Session()

    def apply(amount: bytes, *options: bytes) -> bytes:
        return db.execute(writer, (command, b"k", amount, *options))

    db.store.put(b"k", Value(b"value"))
    db.store.take_changes()
    assert db.execute(watcher, (b"WATCH", b"k")) == OK
    assert apply(b"2", b"lt", b"XX") == b":0\r\n"
    for options in [(b"nx", b"xx"), (b"GT", b"NX"), (b"lt", b"NX"), (b"GT", b"LT"), (b"XX", b"?")]:
        assert apply(b"0", *options).startswith(b"-ERR")
    assert not watcher.dirty and not db.store.take_changes()
    assert apply(b"4", b"nx", b"NX") == b":1\r\n"
    assert watcher.dirty
    assert apply(b"4", b"GT", b"XX") == b":0\r\n"
    assert apply(b"5", b"XX", b"gt", b"XX") == b":1\r\n"
    assert apply(b"0", b"XX", b"LT") == b":1\r\n"
    assert db.store.take_changes() == ((b"k", None),)


def test_expire_checks_seconds_conversion_before_adding_clock() -> None:
    db = Database(Store(clock=lambda: 2_000_000_000_000))
    writer, watcher = Session(), Session()
    original = Value("điện".encode(), True, 4_000_000_000_000)
    db.store.put(b"k", original, replay=True)
    assert db.execute(watcher, (b"WATCH", b"k")) == OK
    for seconds in (b"-9223372036854776", b"-9223372036854777"):
        assert db.execute(writer, (b"EXPIRE", b"k", seconds, b"XX")).startswith(b"-ERR")
        assert db.store.get(b"k") == original
        assert db.store.index.search(b"dien", noaccents=True)[0] == 1
        assert not db.store.changes and not watcher.dirty

    assert db.execute(writer, (b"EXPIRE", b"k", b"-9223372036854775")) == b":1\r\n"
    assert watcher.dirty and db.store.take_changes() == ((b"k", None),)
    assert not db.store.index.docs
