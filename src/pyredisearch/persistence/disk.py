"""Blocking POSIX I/O. Only call in a worker with exclusive file ownership."""

import fcntl
import logging
import os
import shutil
import stat
import zlib
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import BinaryIO

from pyredisearch.persistence.codec import HEADER, MAGIC, CorruptLog, decode, encode, unpack_header
from pyredisearch.search.query import SearchError
from pyredisearch.storage.store import ExpiredDocuments, Store, Value

type Snapshot = tuple[tuple[bytes, Value], ...]


def validate_destination(path: Path) -> None:
    if path.name.endswith((".lock", ".rewrite")):
        raise ValueError("reserved AOF lock or rewrite filename")


def sync_directory(path: Path) -> None:
    fd = os.open(path.parent, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _ensure_directory(directory: Path) -> None:
    if directory == directory.parent:
        return
    if not directory.is_dir():
        _ensure_directory(directory.parent)
        directory.mkdir(mode=0o700, exist_ok=True)
    # The deepest existing directory may be from a crash just after mkdir.
    sync_directory(directory)


def sync(file: BinaryIO) -> None:
    file.flush()
    os.fsync(file.fileno())


def _private(name: str, flags: int) -> int:
    fd = os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise OSError("expected a regular file with a single link")
        return fd
    except BaseException:
        os.close(fd)
        raise


def write_snapshot(path: Path, snapshot: Snapshot) -> None:
    stream = open(path, "xb", opener=_private)
    try:
        with stream:
            stream.write(MAGIC)
            for key, value in snapshot:
                stream.write(encode(((key, value),)))
            sync(stream)
    except BaseException:
        path.unlink(missing_ok=True)
        raise


def verify_snapshot(path: Path, snapshot: Snapshot) -> os.stat_result:
    """Compare the synced image with the immutable cut before pausing the writer."""
    try:
        with open(path, "rb", opener=_private) as stream:
            if stream.read(len(MAGIC)) != MAGIC:
                raise OSError("invalid rewrite header")
            for item in snapshot:
                frame = encode((item,))
                if stream.read(len(frame)) != frame:
                    raise OSError("rewrite frame mismatch")
            if stream.read(1):
                raise OSError("unexpected rewrite tail")
            return os.fstat(stream.fileno())
    except OSError:
        path.unlink(missing_ok=True)
        raise


def replay(
    stream: BinaryIO,
    store: Store,
    *,
    repair: bool = True,
    on_bytes: Callable[[bytes], None] | None = None,
) -> int:
    """Pass only the valid prefix to on_bytes, excluding any torn tail."""
    stream.seek(0)
    magic = stream.read(len(MAGIC))
    if magic != MAGIC:
        raise CorruptLog("bad AOF magic or version")
    if on_bytes is not None:
        on_bytes(magic)
    expired = ExpiredDocuments()
    while True:
        start = stream.tell()
        raw = stream.read(HEADER.size)
        if not raw:
            break
        if len(raw) != HEADER.size:
            break
        n, crc = unpack_header(raw)
        payload = stream.read(n)
        if len(payload) != n:
            break
        try:
            store.apply(decode(payload, crc), expired=expired)
        except SearchError as exc:
            raise CorruptLog(f"invalid document at byte {start}") from exc
        if on_bytes is not None:
            on_bytes(raw)
            on_bytes(payload)
        del payload
    store.expire_due()
    if store.used > store.budget:
        raise ValueError("recovered data exceed maxmemory")
    if stream.tell() != start:
        if not repair:
            raise CorruptLog("incomplete AOF tail")
        logging.warning("Truncating incomplete AOF tail at byte %d", start)
        stream.truncate(start)
        stream.seek(start)
        sync(stream)
    return start


class Disk:
    file: BinaryIO
    lock: BinaryIO
    identity: os.stat_result

    def __init__(self, path: Path) -> None:
        self.path = path
        self.tmp = path.with_name(path.name + ".rewrite")

    def open(self, store: Store) -> int:
        validate_destination(self.path)
        if not self.path.exists():
            _ensure_directory(self.path.parent)
        lock = self.path.with_name(self.path.name + ".lock")
        self.lock = open(lock, "ab", opener=_private)
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            # Create if missing, without truncating a file that appeared concurrently.
            self.file = open(
                self.path, "r+b", opener=lambda name, flags: _private(name, flags | os.O_CREAT)
            )
            try:
                # The sidecar name may have been removed while a writer is active.
                fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.identity = os.fstat(self.file.fileno())
                self.check_end(self.identity.st_size)
                self.tmp.unlink(missing_ok=True)
                if not self.file.seek(0, os.SEEK_END):
                    self.file.write(MAGIC)
                    sync(self.file)
                # A previous writer may have stopped between replace and directory fsync.
                sync_directory(self.path)
                return replay(self.file, store)
            except BaseException:
                self.file.close()
                raise
        except BaseException:
            self.lock.close()
            raise

    @staticmethod
    def _check_path(path: Path, identity: os.stat_result, expected: int) -> None:
        current = path.lstat()
        if (
            not os.path.samestat(current, identity)
            or current.st_nlink != 1
            or current.st_size != expected
        ):
            raise OSError("journal path or length changed")

    def check_end(self, expected: int) -> None:
        # fsync can succeed on an unlinked file. Check the published name too.
        self._check_path(self.path, self.identity, expected)

    def append(self, frames: Iterable[bytes], durable: bool) -> None:
        self.file.writelines(frames)
        if durable:
            sync(self.file)
        else:
            self.file.flush()

    def install(
        self, offset: int, verified: os.stat_result, journal_end: int, delta_crc: int
    ) -> int:
        # The writer is paused only for the delta and atomic handover.
        self.file.seek(offset)
        replacement = open(self.tmp, "r+b", opener=_private)
        try:
            fcntl.flock(replacement, fcntl.LOCK_EX | fcntl.LOCK_NB)
            current = os.fstat(replacement.fileno())
            if (
                not os.path.samestat(current, verified)
                or current.st_size != verified.st_size
                or current.st_ctime_ns != verified.st_ctime_ns
            ):
                raise OSError("rewrite changed after verification")
            if offset > journal_end or os.fstat(self.file.fileno()).st_size != journal_end:
                raise OSError("journal size changed during rewrite")
            replacement.seek(0, os.SEEK_END)
            shutil.copyfileobj(self.file, replacement, 1 << 20)
            sync(replacement)
            end = verified.st_size + journal_end - offset
            if os.fstat(replacement.fileno()).st_size != end:
                raise OSError("incomplete rewrite delta")
            self.file.seek(offset)
            replacement.seek(verified.st_size)
            checksum = 0
            remaining = journal_end - offset
            while remaining:
                size = min(remaining, 1 << 20)
                chunk = self.file.read(size)
                if len(chunk) != size or replacement.read(size) != chunk:
                    raise OSError("rewrite delta mismatch")
                checksum = zlib.crc32(chunk, checksum)
                remaining -= size
            if checksum != delta_crc:
                raise OSError("source delta differs from submitted frames")

            self.check_end(journal_end)
            # The open descriptor can outlive its name during the delta copy.
            self._check_path(self.tmp, verified, end)
            os.replace(self.tmp, self.path)
            self._check_path(self.path, verified, end)
        except BaseException:
            replacement.close()
            self.file.seek(0, os.SEEK_END)
            raise
        old, self.file = self.file, replacement
        self.identity = current
        old.close()
        sync_directory(self.path)
        return end

    def close(self) -> None:
        if self.lock.closed:
            return
        with self.lock, self.file:
            self.tmp.unlink(missing_ok=True)
