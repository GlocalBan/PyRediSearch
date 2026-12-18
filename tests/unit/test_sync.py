import asyncio

import pytest

from pyredisearch.persistence.codec import encode
from pyredisearch.protocol.sync import END, OFFSET, manifest
from pyredisearch.server import replication
from pyredisearch.server.commands import Database
from pyredisearch.storage.store import Store, Value

HISTORY = bytes(range(16))
FIRST = OFFSET.pack(1) + encode(((b"a", Value(b"one")), (b"b", Value(b"two"))))
SECOND = OFFSET.pack(2) + encode(((b"a", None), (b"c", Value("điện".encode(), True))))
MARK = OFFSET.pack(2) + END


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
    raw = manifest(False, HISTORY, 12, 2) + FIRST + SECOND + OFFSET.pack(12) + END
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
        manifest(False, HISTORY, 2, 2) + SECOND + FIRST,
        manifest(False, HISTORY, 2, 2) + FIRST + FIRST,
        manifest(False, HISTORY, 2, 2) + FIRST + SECOND + MARK + SECOND,
        manifest(False, HISTORY, 2, 2) + FIRST + SECOND + MARK + OFFSET.pack(3) + END,
        manifest(False, HISTORY, 2, 2) + FIRST[:-1] + b"!",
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
