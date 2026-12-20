import asyncio
from typing import Literal
from unittest.mock import AsyncMock, Mock

import pytest

from pyredisearch.persistence.codec import HEADER, MASK, OP, encode
from pyredisearch.protocol.resp import MAX_BULK
from pyredisearch.protocol.sync import END, OFFSET, manifest, read_snapshot
from pyredisearch.server import replication
from pyredisearch.server.commands import Database
from pyredisearch.storage.store import Store, Value

HISTORY = bytes(range(16))
FIRST = OFFSET.pack(1) + encode(((b"a", Value(b"one")), (b"b", Value(b"two"))))
SECOND = OFFSET.pack(2) + encode(((b"a", None), (b"c", Value("điện".encode(), True))))
MARK = OFFSET.pack(2) + END
ONE = OFFSET.pack(1) + encode(((b"a", Value(b"one")),))
TWO = OFFSET.pack(2) + encode(((b"b", Value(b"two")),))


def stream(raw: bytes) -> asyncio.StreamReader:
    reader = asyncio.StreamReader()
    reader.feed_data(raw)
    reader.feed_eof()
    return reader


async def test_resume_after_every_possible_cut_in_two_transactions() -> None:
    frames = [FIRST, SECOND]
    payload = manifest(True, HISTORY, 2, 2) + FIRST + SECOND + MARK
    for end in range(len(payload)):
        db = Database()
        link = db.replication
        link.history = HISTORY
        with pytest.raises(asyncio.IncompleteReadError):
            await link._receive(stream(payload[:end]))
        assert not link.online
        expected = int(end >= len(payload) - len(SECOND + MARK)) + int(
            end >= len(payload) - len(MARK)
        )
        assert link.offset == expected
        assert db.store.get(b"b") == (Value(b"two") if expected else None)
        assert db.store.get(b"a") == (Value(b"one") if expected == 1 else None)
        rest = manifest(True, HISTORY, 2, 2 - expected) + b"".join(frames[expected:]) + MARK
        with pytest.raises(asyncio.IncompleteReadError):
            await link._receive(stream(rest + MARK))
        assert link.online and link.partials == 1 and link.offset == link.deltas == 2
        assert not db.store.get(b"a") and db.store.get(b"b") == Value(b"two")
        assert db.store.index.search(b"dien", noaccents=True)[0] == 1


async def test_snapshot_stays_private_at_every_cut() -> None:
    raw = manifest(False, HISTORY, 12, 2) + ONE + TWO + OFFSET.pack(12) + END
    for end in range(len(raw)):
        db = Database()
        db.store.put(b"old", Value(b"ok"), replay=True)
        with pytest.raises(asyncio.IncompleteReadError):
            await db.replication._receive(stream(raw[:end]))
        assert not db.replication.online and not db.replication.history
        assert dict(db.store.items()) == {b"old": Value(b"ok")}


@pytest.mark.parametrize(
    "raw",
    [
        bytes(32),
        manifest(False, HISTORY, 2, 2)[:-1] + b"!" + FIRST,
        manifest(True, HISTORY[::-1], 2, 2),
        manifest(True, HISTORY, 3, 2),
        manifest(True, HISTORY, 2, 2) + SECOND,
        manifest(True, HISTORY, 2, 2) + FIRST + FIRST,
        manifest(True, HISTORY, 2, 2) + FIRST + MARK,
        manifest(True, HISTORY, 1, 1) + FIRST + SECOND,
        manifest(True, HISTORY, 1, 1) + FIRST + MARK,
        manifest(False, HISTORY, 2, 2) + TWO + ONE,
        manifest(False, HISTORY, 2, 2) + ONE + ONE,
        manifest(False, HISTORY, 2, 2) + ONE + TWO + MARK + SECOND,
        manifest(False, HISTORY, 2, 2) + ONE + TWO + MARK + OFFSET.pack(3) + END,
        manifest(False, HISTORY, 2, 2) + ONE[:-1] + b"!",
    ],
)
async def test_reject_mismatched_corrupted_or_out_of_sequence_streams(raw: bytes) -> None:
    link = Database().replication
    link.history = HISTORY
    with pytest.raises(ValueError):
        await link._receive(stream(raw))


async def test_over_budget_delta_invalidates_resume_state() -> None:
    db = Database(Store(200))
    link = db.replication
    link.history = HISTORY
    with pytest.raises(ValueError, match="memory"):
        await link._receive(stream(manifest(True, HISTORY, 1, 1) + FIRST))
    assert not link.history and not link.online
    assert not db.store.nodes and db.store.used == 0
    replacement = manifest(False, HISTORY, 1, 0) + OFFSET.pack(1) + END
    with pytest.raises(asyncio.IncompleteReadError):
        await link._receive(stream(replacement))
    assert link.online and link.offset == 1 and not db.store.nodes


def test_byte_limit_evicts_whole_frames_and_oversized_updates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    link = Database().replication
    link.history = HISTORY
    monkeypatch.setattr(replication, "MAX_HISTORY_BYTES", 5)
    for item, expected in [
        (b"123", [b"123"]),
        (b"45", [b"123", b"45"]),
        (b"6", [b"45", b"6"]),
        (b"123456", []),
        (b"7", [b"7"]),
    ]:
        link.publish((), item, None)
        assert list(link.backlog) == expected
        assert link.backlog_bytes == sum(map(len, expected))


@pytest.mark.parametrize("malformed", [(b"k", None), (b"bad", Value(b"\xff", doc=True))])
async def test_bad_transaction_cannot_leave_partial_changes(
    malformed: tuple[bytes, Value | None],
) -> None:
    db = Database()
    link = db.replication
    link.history = HISTORY
    db.store.put(b"k", Value(b"before", doc=True), replay=True)
    effects = ((b"k", Value(b"after")), malformed)
    raw = manifest(True, HISTORY, 1, 1) + OFFSET.pack(1) + encode(effects)
    with pytest.raises(ValueError):
        await link._receive(stream(raw))
    assert not link.online and link.offset == link.deltas == 0
    assert db.store.get(b"k") == Value(b"before", doc=True)
    assert db.store.index.search(b"before")[0] == 1


@pytest.mark.parametrize(
    "record",
    [
        encode(((b"a", Value(b"duplicate")),)),
        encode(((b"a", Value(b"expired", until=1)),)),
        encode(((b"b", None),)),
        encode(((b"b", Value(b"v")), (b"c", Value(b"extra")))),
    ],
)
async def test_reject_noncanonical_snapshot_without_publishing(record: bytes) -> None:
    db = Database()
    db.store.put(b"old", Value(b"safe"), replay=True)
    raw = manifest(False, HISTORY, 2, 2) + ONE + OFFSET.pack(2) + record + MARK
    with pytest.raises(ValueError, match="snapshot"):
        await db.replication._receive(stream(raw))
    assert list(db.store.items()) == [(b"old", Value(b"safe"))]
    assert not db.replication.online and not db.replication.syncs


async def test_new_delta_can_update_a_snapshot_key() -> None:
    db = Database()
    raw = manifest(False, HISTORY, 1, 1) + ONE + OFFSET.pack(1) + END + SECOND + MARK
    with pytest.raises(asyncio.IncompleteReadError):
        await db.replication._receive(stream(raw))
    assert db.replication.online and db.replication.deltas == 1
    assert db.replication.offset == 2 and list(db.store.nodes) == [b"c"]


async def test_oversized_snapshot_record_is_refused_from_its_header() -> None:
    length = OP.size + 1024 + MAX_BULK + 1
    raw = manifest(False, HISTORY, 1, 1) + OFFSET.pack(1) + HEADER.pack(length, length ^ MASK, 0)
    with pytest.raises(ValueError, match="oversized snapshot"):
        await Database().replication._receive(stream(raw))


async def test_rejected_delta_leaves_live_data_index_and_counters_untouched() -> None:
    db = Database(Store(480, clock=lambda: 100))
    link = db.replication
    link.history = HISTORY
    db.store.put(b"d", Value("mây".encode(), True, 500), replay=True)
    before = list(db.store.items()), db.store.used, db.store.timed
    invalidations: list[bytes] = []
    db.store.invalidate = invalidations.append
    frame = encode(((b"d", None), (b"x", Value(b"one two three", True))))
    with pytest.raises(ValueError, match="memory"):
        await link._receive(stream(manifest(True, HISTORY, 1, 1) + OFFSET.pack(1) + frame))
    assert not link.history and link.offset == link.deltas == 0
    assert (list(db.store.items()), db.store.used, db.store.timed) == before
    assert db.store.index.trie.suggest(b"ma", 1, noaccents=True) == ["mây".encode()]
    assert not invalidations


async def test_check_combined_delta_cost_after_all_removals_and_expiry() -> None:
    now = 10
    db = Database(Store(400, clock=lambda: now))
    link = db.replication
    link.history = HISTORY
    db.store.apply(((b"x", Value(b"old")), (b"y", Value(b"old", until=20))))
    now = 20
    body = Value(b"new", doc=True)
    frame = encode(((b"z", body), (b"x", None), (b"drop", Value(b"x" * 500, until=20))))
    raw = manifest(True, HISTORY, 1, 1) + OFFSET.pack(1) + frame + OFFSET.pack(1) + END
    with pytest.raises(asyncio.IncompleteReadError):
        await link._receive(stream(raw))
    assert link.online and link.offset == 1 and link.partials == 1
    assert dict(db.store.items()) == {b"z": body}
    assert db.store.used == 128 + 1 + 3 + 96 + 3 * 16


@pytest.mark.parametrize("stage", ["manifest", "first", "second", "marker"])
async def test_impossible_snapshot_rejected_before_reading_payload(stage: str) -> None:
    # Supply just enough wire data to prove the image cannot fit or end here.
    minimum = OP.size + HEADER.size
    count, budget = 2, minimum * 2
    header = ONE[: OFFSET.size + HEADER.size]
    prefix = b""
    if stage == "manifest":
        budget -= 1
    elif stage == "first":
        prefix = header
    elif stage == "second":
        prefix = ONE + OFFSET.pack(2) + HEADER.pack(256, 256 ^ MASK, 0)
        budget = 132
    else:
        count = 0
        prefix = header
    db = Database(Store(budget))
    original = db.store
    with pytest.raises(ValueError, match="snapshot"):
        await db.replication._receive(stream(manifest(False, HISTORY, 1, count) + prefix))
    assert db.store is original and not db.replication.online and not db.replication.history


def test_delta_evaluates_live_and_incoming_expiry_at_one_instant() -> None:
    ticks = iter(range(100, 110))
    store = Store(260, clock=lambda: next(ticks))
    store.put(b"a", Value(b"x", until=101), replay=True)
    store.apply(((b"b", Value(b"y", until=101)),), check_budget=True)
    assert store.used == 260 and store.timed == 2
    store.expire_due()
    assert not store.nodes and store.expired == 2


async def test_exact_snapshot_budget_accepts_empty_key_and_value() -> None:
    empty = ((b"", Value(b"")),)
    wire = ONE + OFFSET.pack(2) + encode(empty) + MARK
    budget = len(wire) - len(MARK) - 2 * OFFSET.size
    assert [record async for record in read_snapshot(stream(wire), 2, 2, budget)] == [
        ((b"a", Value(b"one")),),
        empty,
    ]


@pytest.mark.parametrize("version", [1, 2])
async def test_snapshot_writes_coalesce_small_records_preserving_wire_order(version: int) -> None:
    from pyredisearch.protocol.sync import HELLO

    db = Database()
    link = db.replication
    link.history = HISTORY
    writer = Mock(spec=asyncio.StreamWriter)
    writer.drain = AsyncMock()
    writer.is_closing.return_value = True
    writer.transport.get_write_buffer_size.return_value = 0
    records = []
    for i in range(1, 302):
        key = str(i).encode()
        value = Value(b"v" * (MAX_BULK if i == 150 else 400))
        db.store.put(key, value, replay=True)
        records.append((OFFSET.pack(i) if version == 2 else b"") + encode(((key, value),)))
    args = (b"", OFFSET.pack(0)) if version == 2 else ()
    await link._send(writer, args)
    head = manifest(False, HISTORY, 0, len(records)) if version == 2 else HELLO
    tail = (OFFSET.pack(0) if version == 2 else b"") + END
    writes = [call.args[0] for call in writer.write.call_args_list]
    assert b"".join(writes) == head + b"".join(records) + tail
    assert len(writes) < 16
    assert not link.feeds


async def test_partial_batch_keeps_sequence_and_limits_each_buffer() -> None:
    from pyredisearch.protocol.resp import WRITE_CHUNK

    db = Database()
    link = db.replication
    link.history = HISTORY
    writer = Mock(spec=asyncio.StreamWriter)
    writer.is_closing.return_value = True
    writer.drain = AsyncMock()
    writer.transport.get_write_buffer_size.return_value = 0
    for i in range(301):
        link.publish(((b"k", Value(i.to_bytes(2) * 500)),), b"", None)
    await link._send(writer, (HISTORY, OFFSET.pack(30)))
    writes = [call.args[0] for call in writer.write.call_args_list]
    records = b"".join(OFFSET.pack(i) + frame for i, frame in enumerate(link.backlog, 1) if i > 30)
    assert b"".join(writes) == manifest(True, HISTORY, 301, 271) + records + OFFSET.pack(301) + END
    assert max(map(len, writes)) <= WRITE_CHUNK
    assert len(writes) < 16


@pytest.mark.parametrize("numbered", [False, True])
async def test_live_batches_stop_at_journal_fence(numbered: bool) -> None:
    from pyredisearch.protocol.resp import WRITE_CHUNK
    from pyredisearch.protocol.sync import HELLO

    link = Database().replication
    link.history = HISTORY
    writer = Mock(spec=asyncio.StreamWriter)
    writer.is_closing.return_value = False
    writer.transport.get_write_buffer_size.return_value = 0
    writer.drain = AsyncMock()
    gate = asyncio.Event()
    waiting = asyncio.Event()

    class Fence(asyncio.Event):
        async def wait(self) -> Literal[True]:
            waiting.set()
            return await super().wait()

    fence = Fence()
    args = (b"", OFFSET.pack(0)) if numbered else ()
    sender = asyncio.create_task(link._send(writer, args))
    try:
        await asyncio.sleep(0)
        feed = next(iter(link.feeds))
        expected = manifest(False, HISTORY, 0, 0) if numbered else HELLO
        expected += (OFFSET.pack(0) if numbered else b"") + END
        gate.set()
        frames = [encode(((b"k", Value(i.to_bytes(2) * 500)),)) for i in range(301)]
        for i, frame in enumerate(frames, 1):
            feed.send(frame, gate)
            expected += (OFFSET.pack(i) if numbered else b"") + frame
        feed.send(ONE[OFFSET.size :], fence)
        await asyncio.wait_for(waiting.wait(), 2)
        writes = [call.args[0] for call in writer.write.call_args_list]
        assert b"".join(writes) == expected
        assert max(map(len, writes)) <= WRITE_CHUNK
        assert len(writes) < 16
        assert feed.pending == len(ONE) - OFFSET.size

        def stop() -> None:
            writer.is_closing.return_value = True

        writer.drain.side_effect = stop
        fence.set()
        await asyncio.wait_for(sender, 2)
        expected += (OFFSET.pack(302) if numbered else b"") + ONE[OFFSET.size :]
        assert b"".join(call.args[0] for call in writer.write.call_args_list) == expected
        assert not feed.pending
    finally:
        sender.cancel()
        await asyncio.gather(sender, return_exceptions=True)


@pytest.mark.parametrize("size", [1, MAX_BULK])
def test_live_feed_limits_and_large_frame_identity(size: int) -> None:
    writer = Mock(spec=asyncio.StreamWriter)
    writer.is_closing.return_value = False
    feed = replication.Feed(writer)
    data = b"v" * size
    count = min(4096, (16 << 20) // size)
    for _ in range(count):
        feed.send(data, None)
    writer.transport.abort.assert_not_called()
    feed.send(data, None)
    writer.transport.abort.assert_called_once()
    assert feed.pending == size * count
    if size == MAX_BULK:
        assert feed.write_ready(7, numbered=True) == 8
        assert writer.write.call_args_list[0].args[0] == OFFSET.pack(8)
        assert writer.write.call_args_list[1].args[0] is data
        assert feed.pending == size * (count - 1)
