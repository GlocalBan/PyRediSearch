"""Take a live loopback snapshot or verify an existing AOF without repairing it."""

import argparse
import asyncio
import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import BinaryIO

from pyredisearch.persistence.codec import MAGIC, encode
from pyredisearch.persistence.disk import replay, sync, sync_directory
from pyredisearch.protocol.resp import encode as request
from pyredisearch.protocol.sync import OFFSET, read_manifest, read_record
from pyredisearch.storage.store import Store


async def download(stream: BinaryIO, port: int, budget: int) -> tuple[int, str]:
    async with asyncio.timeout(5):
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(request((b"PY.SYNC", b"", OFFSET.pack(0))))
        await writer.drain()
        partial, _, target, count = await read_manifest(reader)
        if partial:
            raise ValueError("expected a full snapshot")
        digest = hashlib.sha256(MAGIC)
        pending = bytearray(MAGIC)
        size = 0
        for number in range(1, count + 1):
            seq, effects = await read_record(reader)
            if seq != number or not effects or len(effects) != 1 or effects[0][1] is None:
                raise ValueError("invalid snapshot record")
            frame = encode(effects)
            size += len(frame)
            if size > budget:
                raise ValueError("snapshot exceeds maxmemory")
            digest.update(frame)
            pending.extend(frame)
            if len(pending) >= 1 << 20:
                await asyncio.to_thread(stream.write, bytes(pending))
                pending.clear()
        if await read_record(reader) != (target, None):
            raise ValueError("invalid snapshot marker")
        if pending:
            await asyncio.to_thread(stream.write, bytes(pending))
        return target, digest.hexdigest()
    finally:
        writer.close()
        await writer.wait_closed()


def check(stream: BinaryIO, budget: int, expected: str | None) -> dict[str, int | str]:
    store = Store(budget)
    length = replay(stream, store, repair=False)
    stream.seek(0)
    checksum = hashlib.sha256()
    while chunk := stream.read(1 << 20):
        checksum.update(chunk)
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


def create(path: Path, port: int, budget: int) -> dict[str, int | str]:
    if os.path.lexists(path):
        raise FileExistsError("File exists")
    fd, temp = tempfile.mkstemp(dir=path.parent, prefix=".pyraof-")
    try:
        with os.fdopen(fd, "w+b") as stream:
            offset, expected = asyncio.run(download(stream, port, budget))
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
            result = create(args.path, args.port, args.maxmemory)
        else:
            with args.path.open("rb") as stream:
                result = check(stream, args.maxmemory, args.sha256)
    except (OSError, EOFError, ValueError) as exc:
        parser.exit(1, f"backup failed: {exc}\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
