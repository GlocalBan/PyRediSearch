"""Create, verify or restore a snapshot without modifying the source."""

import argparse
import asyncio
import hashlib
import io
import json
import os
import ssl
import stat
import tempfile
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from typing import BinaryIO

from pyredisearch.access import read_token
from pyredisearch.persistence.codec import MAGIC, encode
from pyredisearch.persistence.disk import replay, sync, sync_directory, validate_destination
from pyredisearch.protocol.sync import read_manifest, read_snapshot, request_sync
from pyredisearch.storage.store import Store
from pyredisearch.transport import client_tls


async def download(
    stream: BinaryIO,
    port: int,
    budget: int,
    token: bytes | None = None,
    *,
    tls: ssl.SSLContext | None = None,
) -> tuple[int, str]:
    async with asyncio.timeout(5):
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=tls, ssl_shutdown_timeout=2 if tls else None
        )
    try:
        await request_sync(reader, writer, b"", 0, token)
        partial, _, target, count = await read_manifest(reader)
        if partial:
            raise ValueError("expected a full snapshot")
        digest = hashlib.sha256(MAGIC)
        pending = bytearray(MAGIC)
        async for effects in read_snapshot(reader, target, count, budget):
            frame = encode(effects)
            digest.update(frame)
            pending.extend(frame)
            if len(pending) >= 1 << 20:
                await asyncio.to_thread(stream.write, bytes(pending))
                pending.clear()
        if pending:
            await asyncio.to_thread(stream.write, bytes(pending))
        return target, digest.hexdigest()
    finally:
        writer.close()
        await writer.wait_closed()


def _version(stream: BinaryIO) -> tuple[int, int, int] | None:
    try:
        info = os.fstat(stream.fileno())
    except io.UnsupportedOperation:  # In-memory streams have no file metadata.
        return None
    return info.st_size, info.st_mtime_ns, info.st_ctime_ns


def check(stream: BinaryIO, budget: int, expected: str | None) -> dict[str, int | str]:
    store = Store(budget)
    before = _version(stream)
    checksum = hashlib.sha256()
    length = replay(stream, store, repair=False, on_bytes=checksum.update)
    if before is not None and (before[0] != length or before != _version(stream)):
        raise ValueError("backup changed during verification")
    digest = checksum.hexdigest()
    if expected is not None and digest != expected.lower():
        raise ValueError("SHA-256 digest mismatch")
    return {
        "bytes": length,
        "sha256": digest,
        "keys": len(store.nodes),
        "documents": len(store.index.docs),
        "logical_bytes": store.used,
    }


def _check_image(path: Path, verified: os.stat_result, *, before_link: bool) -> None:
    current = path.lstat()
    # Creating and removing hard links changes ctime, but not mtime.
    if (
        not os.path.samestat(verified, current)
        or current.st_nlink != 1
        or current.st_size != verified.st_size
        or current.st_mtime_ns != verified.st_mtime_ns
        or (before_link and current.st_ctime_ns != verified.st_ctime_ns)
    ):
        raise OSError("backup image changed during publication")


def _new_image(
    path: Path, budget: int, write: Callable[[BinaryIO], tuple[int | None, str]]
) -> dict[str, int | str]:
    """Only publish a closed, verified file. Never replace an existing name."""
    validate_destination(path)
    if os.path.lexists(path):
        raise FileExistsError("File exists")
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".pyraof-")
    temp = Path(name)
    identity = None
    try:
        with os.fdopen(fd, "w+b") as stream:
            identity = os.fstat(fd)
            offset, digest = write(stream)
            sync(stream)
            verified = os.fstat(fd)
            report = check(stream, budget, digest)
        _check_image(temp, verified, before_link=True)
        os.link(temp, path)
    finally:
        with suppress(FileNotFoundError):
            if identity is not None and os.path.samestat(identity, temp.lstat()):
                temp.unlink()
    sync_directory(path)
    _check_image(path, verified, before_link=False)
    if offset is not None:
        report["offset"] = offset
    return report


def _open_input(name: str, flags: int) -> int:
    fd = os.open(name, flags | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError("expected a regular backup file")
        return fd
    except BaseException:
        os.close(fd)
        raise


def restore(
    source: Path, path: Path, budget: int, expected: str | None = None
) -> dict[str, int | str]:
    def copy(stream: BinaryIO) -> tuple[None, str]:
        checksum = hashlib.sha256()
        with open(source, "rb", opener=_open_input) as original:
            before = _version(original)
            while data := original.read(1 << 20):
                checksum.update(data)
                stream.write(data)
            if before != _version(original) or (before and before[0] != stream.tell()):
                raise ValueError("backup changed during restore")
        digest = checksum.hexdigest()
        if expected is not None and digest != expected.lower():
            raise ValueError("SHA-256 digest mismatch")
        return None, digest

    return _new_image(path, budget, copy)


def create(
    path: Path,
    port: int,
    budget: int,
    token: bytes | None = None,
    *,
    tls: ssl.SSLContext | None = None,
) -> dict[str, int | str]:
    def save(stream: BinaryIO) -> tuple[int, str]:
        return asyncio.run(download(stream, port, budget, token, tls=tls))

    return _new_image(path, budget, save)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    save = commands.add_parser("create", help="save a live snapshot to a new file")
    save.add_argument("--port", type=int, default=6379)
    save.add_argument("--token-file", type=Path, help="Private replica token file")
    save.add_argument("--tls-ca", type=Path, help="Verify the TLS server against this CA file")
    verify = commands.add_parser("check", help="read-only replay and digest check")
    load = commands.add_parser("restore", help="restore a verified snapshot into a new AOF")
    load.add_argument("source", type=Path)
    for cmd in (verify, load):
        cmd.add_argument("--sha256", help="expected SHA-256 from the original create report")
    for cmd in (save, verify, load):
        cmd.add_argument("path", type=Path)
        cmd.add_argument("--maxmemory", type=int, default=256 << 20)
    args = parser.parse_args()
    if args.maxmemory <= 0:
        parser.error("maxmemory must be positive")
    try:
        if args.action == "create":
            if not 1 <= args.port <= 65535:
                parser.error("invalid port")
            token = read_token(args.token_file) if args.token_file else None
            tls = client_tls(args.tls_ca) if args.tls_ca else None
            result = create(args.path, args.port, args.maxmemory, token, tls=tls)
        elif args.action == "restore":
            result = restore(args.source, args.path, args.maxmemory, args.sha256)
        else:
            with open(args.path, "rb", opener=_open_input) as stream:
                result = check(stream, args.maxmemory, args.sha256)
    except (OSError, EOFError, ValueError) as exc:
        parser.exit(1, f"backup failed: {exc}\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
