"""Blocking POSIX I/O. Only call in a worker with exclusive file ownership."""

import fcntl
import logging
import os
import shutil
from collections.abc import Iterable
from pathlib import Path
from typing import BinaryIO

from pyredisearch.persistence.codec import HEADER, MAGIC, CorruptLog, decode, encode, unpack_header
from pyredisearch.search.query import SearchError
from pyredisearch.storage.store import Store, Value

type Snapshot = tuple[tuple[bytes, Value], ...]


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
        directory.mkdir(exist_ok=True)
    # The deepest existing directory may be from a crash just after mkdir.
    sync_directory(directory)


def sync(file: BinaryIO) -> None:
    file.flush()
    os.fsync(file.fileno())


def write_snapshot(path: Path, snapshot: Snapshot) -> None:
    with path.open("wb") as stream:
        stream.write(MAGIC)
        for key, value in snapshot:
            stream.write(encode(((key, value),)))
        sync(stream)


def replay(stream: BinaryIO, store: Store, *, repair: bool = True) -> int:
    stream.seek(0)
    if stream.read(len(MAGIC)) != MAGIC:
        raise CorruptLog("bad AOF magic or version")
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
            store.apply(decode(payload, crc))
        except SearchError as exc:
            raise CorruptLog(f"invalid document at byte {start}") from exc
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

    def __init__(self, path: Path) -> None:
        self.path = path
        self.tmp = path.with_name(path.name + ".rewrite")

    def open(self, store: Store) -> int:
        if not self.path.exists():
            _ensure_directory(self.path.parent)
        self.lock = self.path.with_name(self.path.name + ".lock").open("ab")
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.tmp.unlink(missing_ok=True)
            self.file = self.path.open("r+b" if self.path.exists() else "w+b")
            try:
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

    def append(self, frames: Iterable[bytes], durable: bool) -> None:
        self.file.writelines(frames)
        if durable:
            sync(self.file)
        else:
            self.file.flush()

    def install(self, offset: int) -> int:
        # The writer is paused only for the delta and atomic handover.
        self.file.seek(offset)
        replacement = self.tmp.open("r+b")
        try:
            replacement.seek(0, os.SEEK_END)
            shutil.copyfileobj(self.file, replacement, 1 << 20)
            sync(replacement)
            end = replacement.tell()
            os.replace(self.tmp, self.path)
        except BaseException:
            replacement.close()
            self.file.seek(0, os.SEEK_END)
            raise
        old, self.file = self.file, replacement
        old.close()
        sync_directory(self.path)
        return end

    def close(self) -> None:
        try:
            self.file.close()
            self.tmp.unlink(missing_ok=True)
        finally:
            self.lock.close()
