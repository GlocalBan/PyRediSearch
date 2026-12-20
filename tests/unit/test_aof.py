import asyncio
import os
import threading
import zlib
from collections.abc import Iterable
from pathlib import Path
from typing import BinaryIO

import pytest

from pyredisearch.persistence import journal as module
from pyredisearch.persistence.codec import MAGIC, CorruptLog, encode
from pyredisearch.persistence.disk import (
    Disk,
    Snapshot,
    replay,
    sync_directory,
    verify_snapshot,
    write_snapshot,
)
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
    assert log.compact(store)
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
        disk.install(len(MAGIC), verify_snapshot(disk.tmp, ((b"k", Value(b"v")),)), len(MAGIC), 0)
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


def test_journals_and_rewrites_are_private_even_with_permissive_umask(tmp_path: Path) -> None:
    path = tmp_path / "new" / "data" / "db.aof"
    disk = Disk(path)
    previous = os.umask(0)
    try:
        disk.open(Store())
        try:
            assert path.parent.stat().st_mode & 0o777 == 0o700
            assert path.parent.parent.stat().st_mode & 0o777 == 0o700
            assert path.stat().st_mode & 0o777 == 0o600
            assert os.fstat(disk.lock.fileno()).st_mode & 0o777 == 0o600
            write_snapshot(disk.tmp, ((b"k", Value(b"v")),))
            assert disk.tmp.stat().st_mode & 0o777 == 0o600
            disk.install(
                len(MAGIC), verify_snapshot(disk.tmp, ((b"k", Value(b"v")),)), len(MAGIC), 0
            )
            assert path.stat().st_mode & 0o777 == 0o600
        finally:
            disk.close()
    finally:
        os.umask(previous)


@pytest.mark.parametrize("name", ["db.aof", "db.aof.lock"])
@pytest.mark.parametrize("link", ["symbolic", "hard"])
def test_refuse_linked_journal_or_lock(tmp_path: Path, name: str, link: str) -> None:
    other = tmp_path / "other"
    other.write_bytes(MAGIC + b"partial")
    path = tmp_path / name
    if link == "symbolic":
        path.symlink_to(other)
    else:
        path.hardlink_to(other)
    disk = Disk(tmp_path / "db.aof")
    with pytest.raises(OSError):
        disk.open(Store())
        disk.close()
    assert other.read_bytes() == MAGIC + b"partial"


def test_snapshot_cannot_truncate_an_existing_file(tmp_path: Path) -> None:
    path = tmp_path / "temp"
    path.write_bytes(b"keep")
    with pytest.raises(FileExistsError):
        write_snapshot(path, ())
    assert path.read_bytes() == b"keep"


def test_failed_snapshot_releases_its_own_file_for_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "snapshot"

    def fail(stream: object) -> None:
        raise OSError("snapshot sync failed")

    with monkeypatch.context() as patch:
        patch.setattr("pyredisearch.persistence.disk.sync", fail)
        with pytest.raises(OSError, match="snapshot sync failed"):
            write_snapshot(path, ())
    assert not path.exists()
    write_snapshot(path, ())
    assert path.read_bytes() == MAGIC


def test_existing_permissions_preserved_and_fifo_rejected(tmp_path: Path) -> None:
    path = tmp_path / "journal"
    path.write_bytes(MAGIC)
    path.chmod(0o640)
    disk = Disk(path)
    disk.open(Store())
    disk.close()
    assert path.stat().st_mode & 0o777 == 0o640
    path.unlink()
    os.mkfifo(path)
    with pytest.raises(OSError, match="regular file"):
        disk.open(Store())


async def test_automatic_rewrite_uses_completed_bytes_and_resets_growth_baseline(
    tmp_path: Path,
) -> None:
    path = tmp_path / "log"
    value = Value(b"x" * 120)
    frame = encode(((b"k", value),))
    threshold = len(MAGIC) + 2 * len(frame)
    store = Store()
    log = Journal(path, "always", auto_rewrite_min_bytes=threshold)
    await log.start(store)
    try:
        assert log.base_size == len(MAGIC)
        for _ in range(2):
            store.put(b"k", value)
            log.submit(store.take_changes())
            assert not log.compact(store, automatic=True)
            assert await log.barrier()
        assert log.end == threshold
        assert log.compact(store, automatic=True)
        assert log.rewrite and not log.compact(store) and not log.compact(store, automatic=True)
        await log.rewrite
        assert log.end == log.base_size == path.stat().st_size == len(MAGIC) + len(frame)
        assert log.rewrites == 1
        store.put(b"k", value)
        log.submit(store.take_changes())
        assert await log.barrier()
        assert log.end == threshold and log.end < log.base_size * 2
        assert not log.compact(store, automatic=True)
        assert log.compact(store)
        assert log.rewrite
        await log.rewrite
        assert log.rewrites == 2
    finally:
        await log.close()

    log = Journal(path, "always", auto_rewrite_min_bytes=1)
    await log.start(Store())
    try:
        assert log.base_size == log.end == len(MAGIC) + len(frame)
        assert not log.compact(store, automatic=True)
    finally:
        await log.close()


async def test_auto_rewrite_backs_off_after_snapshot_error_and_respects_ttl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 1000
    store = Store(clock=lambda: now)
    path = tmp_path / "log"
    monkeypatch.setattr(module, "monotonic", lambda: now / 1000)
    log = Journal(path, "always", auto_rewrite_min_bytes=1)
    await log.start(store)

    def fail(file: Path, snapshot: Snapshot) -> None:
        raise OSError("cannot write snapshot")

    try:
        store.put(b"old", Value(b"gone", True, 1002))
        log.submit(store.take_changes())
        assert await log.barrier()
        with monkeypatch.context() as patch:
            patch.setattr(module, "write_snapshot", fail)
            assert log.compact(store, automatic=True)
            assert log.rewrite
            await log.rewrite
        assert log.rewrite_status == "failed" and log.rewrite_failures == 1
        assert not log.failed
        now += 59_999
        assert not log.compact(store, automatic=True)
        assert b"old" in store.nodes
        now += 1
        assert log.compact(store, automatic=True)
        assert b"old" not in store.nodes and not store.index.docs
        assert log.rewrite
        await log.rewrite
        assert path.read_bytes() == MAGIC
        assert log.rewrites == log.rewrite_failures == 1
        assert log.rewrite_status == "ok"
    finally:
        await log.close()


async def test_disabled_or_failed_journal_skips_automatic_rewrite(tmp_path: Path) -> None:
    for threshold in (0, 1):
        store = Store()
        log = Journal(tmp_path / f"log{threshold}", "always", auto_rewrite_min_bytes=threshold)
        await log.start(store)
        try:
            store.put(b"x", Value(b"v"))
            log.submit(store.take_changes())
            assert await log.barrier()
            log.failed = bool(threshold)
            assert not log.compact(store, automatic=True)
            assert log.rewrite is None
        finally:
            await log.close()


@pytest.mark.parametrize("fault", ["short", "flip", "missing-frame"])
async def test_damaged_rewrite_never_replaces_acknowledged_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    path = tmp_path / "db"
    store = Store()
    log = Journal(path, "always")
    await log.start(store)

    def damaged(file: Path, image: Snapshot) -> None:
        write_snapshot(file, image)
        data = bytearray(file.read_bytes())
        if fault == "short":
            data.pop()
        elif fault == "flip":
            data[-1] ^= 1
        else:
            del data[len(MAGIC) + len(encode(image[:1])) :]
        file.write_bytes(data)

    try:
        for key in (b"a", b"b"):
            store.put(key, Value(key))
            log.submit(store.take_changes())
        assert await log.barrier()
        original = path.stat().st_ino
        with monkeypatch.context() as patch:
            patch.setattr(module, "write_snapshot", damaged)
            assert log.compact(store) and log.rewrite
            await log.rewrite
        assert path.stat().st_ino == original
        assert log.rewrite_failures == 1 and not log.failed
        assert not log.disk.tmp.exists()
        assert log.compact(store) and log.rewrite
        await log.rewrite
        assert log.rewrites == 1
    finally:
        await log.close()
    recovered = Store()
    with path.open("rb") as stream:
        replay(stream, recovered, repair=False)
    assert dict(recovered.items()) == {b"a": Value(b"a"), b"b": Value(b"b")}


@pytest.mark.parametrize("fault", ["short", "flip", "changed-image"])
def test_install_checks_live_delta_and_verified_image(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    path = tmp_path / "db"
    disk = Disk(path)
    offset = disk.open(Store())
    frame = encode(((b"delta", Value(b"v")),))
    try:
        write_snapshot(disk.tmp, ())
        verified = verify_snapshot(disk.tmp, ())
        disk.append([frame], durable=True)
        if fault == "changed-image":
            disk.tmp.write_bytes(b"")
        else:

            def damage(src: object, dest: BinaryIO, length: int) -> None:
                dest.write(frame[:-1] if fault == "short" else frame[:-1] + b"!")

            monkeypatch.setattr("shutil.copyfileobj", damage)
        with pytest.raises(OSError):
            disk.install(offset, verified, offset + len(frame), zlib.crc32(frame))
        assert path.read_bytes() == MAGIC + frame
    finally:
        disk.close()


@pytest.mark.parametrize("fault", ["flip", "swap", "valid-replacement"])
async def test_rewrite_rejects_damage_already_in_source_delta(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    path = tmp_path / "log"
    store = Store()
    log = Journal(path, "always")
    await log.start(store)
    release = threading.Event()

    def paused(file: Path, snapshot: Snapshot) -> None:
        assert release.wait(5)
        write_snapshot(file, snapshot)

    monkeypatch.setattr(module, "write_snapshot", paused)
    try:
        store.put(b"before", Value(b"start"))
        prefix = log.submit(store.take_changes())
        assert log.compact(store) and log.rewrite
        # The first append batch straddles the snapshot cut.
        first = log.submit(((b"k", Value(b"1")),))
        assert await log.barrier()
        second = log.submit(((b"k", Value(b"2")),))
        assert await log.barrier()
        if fault == "swap":
            damaged = second + first
        elif fault == "valid-replacement":
            damaged = first + encode(((b"k", Value(b"3")),))
        else:
            damaged = first + second[:-1] + b"!"
        original = path.stat().st_ino
        with path.open("r+b") as stream:
            stream.seek(len(MAGIC) + len(prefix))
            stream.write(damaged)
        release.set()
        await log.rewrite
        assert log.failed and log.rewrite_status == "failed"
        assert not await log.barrier()
        assert log.rewrite_failures == 1 and log.rewrites == 0
        assert path.stat().st_ino == original
    finally:
        release.set()
        await log.close()


async def test_delta_verification_spans_blocks_and_excludes_inflight_prefix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "log"
    log = Journal(path, "always")
    store = Store()
    await log.start(store)
    loop = asyncio.get_running_loop()
    writing = asyncio.Event()
    append, install = threading.Event(), threading.Event()
    original = log.disk.append

    def pause(frames: Iterable[bytes], durable: bool) -> None:
        loop.call_soon_threadsafe(writing.set)
        assert append.wait(5)
        original(frames, durable)

    def snapshot(file: Path, image: Snapshot) -> None:
        assert install.wait(5)
        write_snapshot(file, image)

    monkeypatch.setattr(log.disk, "append", pause)
    monkeypatch.setattr(module, "write_snapshot", snapshot)
    try:
        store.put(b"prefix", Value(b"before"))
        log.submit(store.take_changes())
        await asyncio.wait_for(writing.wait(), 3)
        assert log.compact(store) and log.rewrite
        append.set()
        for key, data in [(b"large", bytes(1 << 20)), (b"last", b"end")]:
            store.put(key, Value(data))
            log.submit(store.take_changes())
            assert await log.barrier()
        install.set()
        await log.rewrite
        assert log.rewrites == 1 and not log.failed
        assert log.delta is None
        store.put(b"later", Value(b"after"))
        log.submit(store.take_changes())
        assert await log.barrier()
    finally:
        append.set()
        install.set()
        await log.close()
    restored = Store()
    with path.open("rb") as source:
        assert replay(source, restored, repair=False) == log.end
    assert list(restored.items()) == list(store.items())


@pytest.mark.parametrize("name", ["db.lock", "db.rewrite"])
def test_reserved_journal_name_rejected_before_cleanup(tmp_path: Path, name: str) -> None:
    path = tmp_path / name
    sibling = tmp_path / (name + ".rewrite")
    sibling.write_bytes(b"keep")
    with pytest.raises(ValueError, match="reserved"):
        Disk(path).open(Store())
    assert list(tmp_path.iterdir()) == [sibling]


def test_rewrite_does_not_replace_a_different_journal(tmp_path: Path) -> None:
    path = tmp_path / "live"
    disk = Disk(path)
    end = disk.open(Store())
    try:
        write_snapshot(disk.tmp, ())
        verified = verify_snapshot(disk.tmp, ())
        path.rename(tmp_path / "moved")
        path.write_bytes(MAGIC)
        inode = path.stat().st_ino
        with pytest.raises(OSError, match="journal path"):
            disk.install(end, verified, end, 0)
        assert path.stat().st_ino == inode
    finally:
        disk.close()


@pytest.mark.parametrize("doc,size", [(False, 0), (False, 1 << 20), (True, 65536)])
def test_single_value_frame_matches_v1_without_staging_the_body(
    doc: bool, size: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pyredisearch.persistence.codec import HEADER, MASK, OP

    key = b"\x00" * 1024
    body = b"x" * size
    value = Value(body, doc, 123456789)
    payload = OP.pack(2 if doc else 1, len(key), size, value.until) + key + body
    expected = HEADER.pack(len(payload), len(payload) ^ MASK, zlib.crc32(payload)) + payload
    checksum = zlib.crc32
    seen_body = False

    def observe(data: bytes, crc: int = 0) -> int:
        nonlocal seen_body
        if data is body:
            seen_body = True
        return checksum(data, crc)

    monkeypatch.setattr(zlib, "crc32", observe)
    assert encode(((key, value),)) == expected
    assert seen_body


@pytest.mark.parametrize("fault", ["swap", "extra-link", "missing-rename"])
def test_rewrite_checks_both_names_at_handover(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    path = tmp_path / "live"
    disk = Disk(path)
    offset = disk.open(Store())
    frame = encode(((b"ack", Value(b"keep")),))
    try:
        write_snapshot(disk.tmp, ())
        verified = verify_snapshot(disk.tmp, ())
        disk.append([frame], durable=True)
        if fault == "missing-rename":
            monkeypatch.setattr(os, "replace", lambda src, dst: None)
        else:

            def interfere(src: BinaryIO, dst: BinaryIO, length: int) -> None:
                dst.write(src.read(length))
                if fault == "swap":
                    disk.tmp.unlink()
                    disk.tmp.write_bytes(MAGIC + encode(((b"ack", Value(b"lost")),)))
                else:
                    (tmp_path / "alias").hardlink_to(disk.tmp)

            monkeypatch.setattr("shutil.copyfileobj", interfere)
        with pytest.raises(OSError, match="path or length"):
            disk.install(offset, verified, offset + len(frame), zlib.crc32(frame))
        assert path.read_bytes() == MAGIC + frame
        assert path.stat().st_nlink == 1
    finally:
        disk.close()


def test_large_transaction_preserves_frame_and_checksums_bodies_in_place(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pyredisearch.persistence.codec import HEADER, MASK, OP, decode

    a = b"a" * (64 << 10)
    b = b"b" * (1 << 20)
    effects = ((b"a", Value(a, True, 42)), (b"d", None), (b"s", Value(b"x")), (b"b", Value(b)))
    payload = (
        OP.pack(2, 1, len(a), 42)
        + b"a"
        + a
        + OP.pack(0, 1, 0, 0)
        + b"d"
        + OP.pack(1, 1, 1, 0)
        + b"sx"
        + OP.pack(1, 1, len(b), 0)
        + b"b"
        + b
    )
    checksum = zlib.crc32
    crc = checksum(payload)
    seen: list[bytes | bytearray] = []

    def observe(data: bytes | bytearray, seed: int = 0) -> int:
        if data is a or data is b:
            seen.append(data)
        return checksum(data, seed)

    monkeypatch.setattr(zlib, "crc32", observe)
    assert encode(effects) == HEADER.pack(len(payload), len(payload) ^ MASK, crc) + payload
    assert seen == [a, b]
    assert decode(payload, crc) == effects


def test_expired_documents_reuse_only_verified_bytes_within_one_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from collections import Counter

    from pyredisearch.search.query import analyze

    calls: list[bytes] = []

    def count(data: bytes) -> Counter[str]:
        calls.append(data)
        return analyze(data)

    monkeypatch.setattr("pyredisearch.storage.store.analyze", count)
    path = tmp_path / "db"
    body = "tiếng Việt".encode()
    frames = b"".join(encode(((b"k", Value(body, True, i)),)) for i in range(1, 101))
    invalid = b"\xff" + body[1:]
    bad = encode(((b"guard", None), (b"k", Value(invalid, True, 100))))
    path.write_bytes(MAGIC + frames + bad)
    for _ in range(2):
        store = Store(clock=lambda: 100)
        store.put(b"guard", Value(b"original"), replay=True)
        store.put(b"k", Value(b"old"), replay=True)
        with path.open("r+b") as stream, pytest.raises(CorruptLog, match="invalid document"):
            replay(stream, store)
        assert list(store.items()) == [(b"guard", Value(b"original"))]
        assert not store.timers and not store.index.docs
        assert calls == [body, invalid]
        calls.clear()
        assert path.read_bytes() == MAGIC + frames + bad


@pytest.mark.parametrize("when", ["before", "during"])
async def test_final_everysec_sync_reports_a_detached_journal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, when: str
) -> None:
    path = tmp_path / "log"
    log = Journal(path, "everysec")
    await log.start(Store())
    log.last_sync = float("inf")
    frame = log.submit(((b"ack", Value(b"kept")),))
    assert await log.barrier() and log.dirty
    detached = tmp_path / "detached"

    def detach() -> None:
        path.rename(detached)
        path.write_bytes(MAGIC)

    if when == "before":
        detach()
    else:
        append = log.disk.append

        def swap(frames: Iterable[bytes], durable: bool) -> None:
            append(frames, durable)
            detach()

        monkeypatch.setattr(log.disk, "append", swap)

    with pytest.raises(OSError, match="journal path"):
        await log.close()
    assert log.failed and log.disk.file.closed and log.disk.lock.closed
    assert path.read_bytes() == MAGIC and detached.read_bytes() == MAGIC + frame


@pytest.mark.parametrize("failure", [True, False])
async def test_final_everysec_sync_only_counts_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: bool
) -> None:
    log = Journal(tmp_path / "log", "everysec")
    await log.start(Store())
    log.last_sync = float("inf")
    log.submit(((b"last", Value(b"value")),))
    assert await log.barrier() and log.dirty
    if failure:

        def fail(stream: BinaryIO) -> None:
            raise OSError("sync failed")

        monkeypatch.setattr("pyredisearch.persistence.disk.sync", fail)
        with pytest.raises(OSError, match="sync failed"):
            await log.close()
    else:
        await log.close()
    assert log.failed == log.dirty == failure
    assert log.syncs == int(not failure)
    assert log.disk.file.closed and log.disk.lock.closed


@pytest.mark.parametrize("rewrite", [False, True])
def test_missing_sidecar_cannot_admit_second_writer(tmp_path: Path, rewrite: bool) -> None:
    path = tmp_path / "db"
    disk = Disk(path)
    end = disk.open(Store())
    try:
        if rewrite:
            write_snapshot(disk.tmp, ())
            disk.install(end, verify_snapshot(disk.tmp, ()), end, 0)
        write_snapshot(disk.tmp, ())
        (tmp_path / "db.lock").unlink()
        with pytest.raises(BlockingIOError):
            Disk(path).open(Store())
        assert disk.tmp.read_bytes() == MAGIC
        disk.append([encode(((b"key", Value(b"ack")),))], durable=True)
    finally:
        disk.close()

    recovered = Store()
    second = Disk(path)
    second.open(recovered)
    second.close()
    assert recovered.get(b"key") == Value(b"ack")


@pytest.mark.parametrize("phase", ["start", "close"])
async def test_cancellation_waits_for_disk_ownership(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    path = tmp_path / "db"
    log = Journal(path, "always")
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()

    def pause() -> None:
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(5)

    if phase == "start":
        original = log.disk.open

        def opening(store: Store) -> int:
            end = original(store)
            pause()
            return end

        monkeypatch.setattr(log.disk, "open", opening)
        task = asyncio.create_task(log.start(Store()))
    else:
        await log.start(Store())
        append = log.disk.append

        def writing(frames: Iterable[bytes], durable: bool) -> None:
            pause()
            append(frames, durable)

        monkeypatch.setattr(log.disk, "append", writing)
        log.submit(((b"k", Value(b"v")),))
        task = asyncio.create_task(log.close())

    try:
        await asyncio.wait_for(entered.wait(), 3)
        for _ in range(2):
            task.cancel()
            await asyncio.sleep(0)
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert log.disk.file.closed and log.disk.lock.closed
    assert log.worker is None or (log.worker.done() and not log.worker.cancelled())
    recovered = Store()
    disk = Disk(path)
    disk.open(recovered)
    disk.close()
    assert recovered.get(b"k") == (Value(b"v") if phase == "close" else None)


def test_repeated_close_leaves_successor_snapshot_alone(tmp_path: Path) -> None:
    old = Disk(tmp_path / "db")
    old.open(Store())
    old.close()
    current = Disk(old.path)
    current.open(Store())
    try:
        write_snapshot(current.tmp, ())
        old.close()
        assert current.tmp.read_bytes() == MAGIC
    finally:
        current.close()


async def test_concurrent_close_shares_drain_and_final_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = Journal(tmp_path / "db", "everysec")
    await log.start(Store())
    log.last_sync = float("inf")
    log.submit(((b"k", Value(b"v")),))
    assert await log.barrier() and log.dirty
    loop = asyncio.get_running_loop()
    syncing = asyncio.Event()
    release = threading.Event()
    append = log.disk.append

    def pause(frames: Iterable[bytes], durable: bool) -> None:
        loop.call_soon_threadsafe(syncing.set)
        assert release.wait(5)
        append(frames, durable)

    monkeypatch.setattr(log.disk, "append", pause)
    first = asyncio.create_task(log.close())
    try:
        await asyncio.wait_for(syncing.wait(), 3)
        second = asyncio.create_task(log.close())
        await asyncio.sleep(0)
        first.cancel()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await first
    await second
    await log.close()
    assert log.syncs == 1 and not log.dirty and not log.failed
    assert log.disk.lock.closed and log.disk.file.closed
