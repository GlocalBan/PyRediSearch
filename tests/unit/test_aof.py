import asyncio
import os
import threading
from collections.abc import Iterable
from pathlib import Path

import pytest

from pyredisearch.persistence import journal as module
from pyredisearch.persistence.codec import MAGIC, CorruptLog, encode
from pyredisearch.persistence.disk import Disk, Snapshot, replay, sync_directory, write_snapshot
from pyredisearch.persistence.journal import Journal
from pyredisearch.storage.store import Store, Value


def test_vector_and_all_torn_tails(tmp_path: Path) -> None:
    frame = encode(((b"k", Value(b"v")),))
    assert frame.hex() == "00000013ffffffec4af02b7a01000000010000000100000000000000006b76"
    complete = MAGIC + frame
    last = encode(((b"a", Value(b"x")), (b"k", None)))
    path = tmp_path / "x"
    for cut in range(len(last)):
        path.write_bytes(complete + last[:cut])
        store = Store()
        with path.open("r+b") as f:
            assert replay(f, store) == len(complete)
        assert path.read_bytes() == complete
        assert store.get(b"k") == Value(b"v")
        assert not store.get(b"a")


@pytest.mark.parametrize("location", [0, 8, 14, 17, -1])
def test_corruption_is_fatal(tmp_path: Path, location: int) -> None:
    path = tmp_path / "x"
    damaged = bytearray(MAGIC + encode(((b"k", Value(b"x")),)))
    damaged[location] ^= 1
    path.write_bytes(damaged)
    with pytest.raises(CorruptLog), path.open("r+b") as f:
        replay(f, Store())
    assert path.read_bytes() == damaged


@pytest.mark.parametrize("interrupted", [Path("data"), Path("data/db")])
def test_new_aof_retries_interrupted_mkdir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, interrupted: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    path = Path("data/db/log")
    published: list[Path] = []
    inject = True

    def publish(entry: Path) -> None:
        if inject and entry == interrupted:
            raise OSError("interrupted mkdir")
        sync_directory(entry)
        published.append(entry)

    monkeypatch.setattr("pyredisearch.persistence.disk.sync_directory", publish)
    with pytest.raises(OSError, match="interrupted mkdir"):
        Disk(path).open(Store())
    # The new directory is visible, but its name may still be lost on power failure.
    assert interrupted.is_dir()
    assert not path.exists()
    inject = False
    disk = Disk(path)
    disk.open(Store())
    disk.close()
    assert published == [Path("data"), Path("data/db"), path]


def test_reopen_retries_failed_directory_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "log"

    def fail(file: Path) -> None:
        if file == path:
            raise OSError("directory sync failed")
        sync_directory(file)

    with monkeypatch.context() as patch:
        patch.setattr("pyredisearch.persistence.disk.sync_directory", fail)
        for _ in range(2):
            with pytest.raises(OSError, match="directory sync failed"):
                Disk(path).open(Store())
            assert path.read_bytes() == MAGIC

    disk = Disk(path)
    assert disk.open(Store()) == len(MAGIC)
    disk.close()


async def test_idle_sync_and_client_cancellation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = Journal(tmp_path / "x", "everysec")
    await log.start(Store())
    release = threading.Event()
    synced = asyncio.Event()
    loop = asyncio.get_running_loop()
    original = log.disk.append

    def slow(frames: Iterable[bytes], durable: bool) -> None:
        assert release.wait(4)
        original(frames, durable)
        if durable:
            loop.call_soon_threadsafe(synced.set)

    monkeypatch.setattr(log.disk, "append", slow)
    log.submit(((b"k", Value(b"v")),))
    waiter = asyncio.create_task(log.barrier())
    await asyncio.sleep(0.02)
    assert not waiter.done()
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    release.set()
    assert await log.barrier()
    async with asyncio.timeout(3):
        await synced.wait()
    await log.close()


async def test_rewrite_preserves_live_delta(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "x"
    store = Store(260)
    log = Journal(path, "always")
    await log.start(store)
    release = threading.Event()
    original = write_snapshot

    def slow(file: Path, snapshot: Snapshot) -> None:
        assert release.wait(5)
        original(file, snapshot)

    monkeypatch.setattr(module, "write_snapshot", slow)
    for k in (b"a", b"b"):
        store.put(k, Value(k))
        log.submit(store.take_changes())
    log.compact(tuple(store.items()))
    store.get(b"a", touch=True)
    store.put(b"c", Value(b"c"))
    log.submit(store.take_changes())
    assert await log.barrier()
    release.set()
    assert log.rewrite
    await log.rewrite
    assert log.rewrite_status == "ok"
    log.submit(((b"c", Value(b"d")),))
    await log.close()
    result = Store(260)
    second = Journal(path, "always")
    await second.start(result)
    assert result.get(b"a") and result.get(b"c") == Value(b"d")
    assert result.get(b"b") is None
    await second.close()


def test_process_lock_and_failed_replace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "x"
    disk = Disk(path)
    disk.open(Store())
    with pytest.raises(BlockingIOError):
        Disk(path).open(Store())
    original = path.read_bytes()
    write_snapshot(disk.tmp, ((b"k", Value(b"v")),))

    def fail(src: Path, dest: Path) -> None:
        raise OSError("injected failure")

    monkeypatch.setattr(os, "replace", fail)
    with pytest.raises(OSError):
        disk.install(len(MAGIC))
    disk.close()
    assert path.read_bytes() == original


async def test_write_error_latches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    log = Journal(tmp_path / "x", "always")
    await log.start(Store())

    def fail(frames: Iterable[bytes], durable: bool) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(log.disk, "append", fail)
    log.submit(((b"k", Value(b"v")),))
    assert not await log.barrier()
    assert log.failed
    await log.close()


@pytest.mark.parametrize(
    "last",
    [
        (b"k", None),
        (b"doc", Value(b"\xff", doc=True)),
        (b"doc", Value(b"\xff", doc=True, until=1)),
        (b"doc", Value(b"-", doc=True)),
        (b"doc", Value(b"x" * 65, doc=True)),
    ],
)
def test_bad_effect_never_applies_a_transaction_prefix(
    tmp_path: Path, last: tuple[bytes, Value | None]
) -> None:
    original = Value(b"original", doc=True, until=100)
    valid = encode(((b"k", original),))
    invalid = encode(((b"k", Value(b"replacement")), (b"other", Value(b"x")), last))
    path = tmp_path / "log"
    image = MAGIC + valid + invalid
    path.write_bytes(image)
    store = Store(clock=lambda: 10)
    with path.open("r+b") as stream, pytest.raises(CorruptLog):
        replay(stream, store)
    assert path.read_bytes() == image
    assert list(store.items()) == [(b"k", original)]
    assert store.index.search(b"original")[0] == 1
    assert store.timed == 1 and store.timers == [(100, b"k")]


def test_successive_frames_can_update_the_same_key(tmp_path: Path) -> None:
    path = tmp_path / "log"
    path.write_bytes(
        MAGIC
        + encode(((b"k", Value(b"one", doc=True)), (b"b", Value(b"two", doc=True))))
        + encode(((b"k", Value(b"three", doc=True)), (b"b", None)))
    )
    store = Store()
    with path.open("rb") as stream:
        replay(stream, store, repair=False)
    assert list(store.items()) == [(b"k", Value(b"three", doc=True))]
    assert set(store.index.postings) == {"three"}
