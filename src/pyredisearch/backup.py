"""Take a live loopback snapshot or verify an existing AOF without repairing it."""

import argparse
import asyncio
import hashlib
import io
import json
import os
import ssl
import tempfile
from pathlib import Path
from typing import BinaryIO

from pyredisearch.access import read_token
from pyredisearch.persistence.codec import MAGIC, encode
from pyredisearch.persistence.disk import replay, sync, sync_directory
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


def create(
    path: Path,
    port: int,
    budget: int,
    token: bytes | None = None,
    *,
    tls: ssl.SSLContext | None = None,
) -> dict[str, int | str]:
    if os.path.lexists(path):
        raise FileExistsError("File exists")
    fd, temp = tempfile.mkstemp(dir=path.parent, prefix=".pyraof-")
    try:
        with os.fdopen(fd, "w+b") as stream:
            offset, expected = asyncio.run(download(stream, port, budget, token, tls=tls))
            sync(stream)
            report = check(stream, budget, expected)
        # A concurrent creator must win even if it appeared during verification.
        os.link(temp, path)
    finally:
        os.unlink(temp)
    sync_directory(path)
    return {**report, "offset": offset}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    save = commands.add_parser("create", help="save a live snapshot to a new file")
    save.add_argument("--port", type=int, default=6379)
    save.add_argument("--token-file", type=Path, help="Private replica token file")
    save.add_argument("--tls-ca", type=Path, help="Verify the TLS server against this CA file")
    verify = commands.add_parser("check", help="read-only replay and digest check")
    verify.add_argument("--sha256", help="expected SHA-256 from the original create report")
    for cmd in (save, verify):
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
        else:
            with args.path.open("rb") as stream:
                result = check(stream, args.maxmemory, args.sha256)
    except (OSError, EOFError, ValueError) as exc:
        parser.exit(1, f"backup failed: {exc}\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
