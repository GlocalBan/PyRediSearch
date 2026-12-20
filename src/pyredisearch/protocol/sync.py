"""Sequenced envelopes for snapshot and delta records. The AOF codec stays unchanged."""

import asyncio
import struct
import zlib
from collections.abc import AsyncIterator

from pyredisearch.persistence.codec import HEADER, OP, decode, unpack_header
from pyredisearch.protocol.resp import MAX_BULK, OK, encode
from pyredisearch.storage.store import Effects

HELLO = b"+PYRSYNC1\r\n"
HELLO2 = b"+PYRSYNC2\r\n"
END = bytes(HEADER.size)
OFFSET = struct.Struct("!Q")
MANIFEST = struct.Struct("!B16sQQ")
CRC = struct.Struct("!I")


async def request_sync(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    history: bytes,
    offset: int,
    token: bytes | None,
) -> None:
    async with asyncio.timeout(5):
        if token is not None:
            writer.write(encode((b"AUTH", b"replica", token)))
            await writer.drain()
            if await reader.readexactly(len(OK)) != OK:
                raise ValueError("replication authentication failed")
        writer.write(encode((b"PY.SYNC", history, OFFSET.pack(offset))))
        await writer.drain()


def manifest(partial: bool, history: bytes, target: int, count: int) -> bytes:
    data = MANIFEST.pack(partial, history, target, count)
    return HELLO2 + data + CRC.pack(zlib.crc32(data))


async def read_manifest(reader: asyncio.StreamReader) -> tuple[bool, bytes, int, int]:
    async with asyncio.timeout(5):
        if await reader.readexactly(len(HELLO2)) != HELLO2:
            raise ValueError("invalid upstream handshake")
        data = await reader.readexactly(MANIFEST.size)
        checksum = await reader.readexactly(CRC.size)
    mode, history, target, count = MANIFEST.unpack(data)
    if mode > 1 or checksum != CRC.pack(zlib.crc32(data)):
        raise ValueError("invalid replication manifest")
    return bool(mode), history, target, count


async def read_record(
    reader: asyncio.StreamReader, *, snapshot_budget: int | None = None
) -> tuple[int, Effects | None]:
    async with asyncio.timeout(6):
        (seq,) = OFFSET.unpack(await reader.readexactly(OFFSET.size))
        raw = await reader.readexactly(HEADER.size)
        if raw == END:
            return seq, None
        length, crc = unpack_header(raw)
        if snapshot_budget is not None:
            if length > OP.size + 1024 + MAX_BULK:
                raise ValueError("oversized snapshot record")
            if length < OP.size or HEADER.size + length > snapshot_budget:
                raise ValueError("invalid snapshot record size")
        data = await reader.readexactly(length)
    return seq, decode(data, crc)


async def read_snapshot(
    reader: asyncio.StreamReader, target: int, count: int, budget: int
) -> AsyncIterator[Effects]:
    """A full image has exactly one live value per key, even if its TTL has since elapsed."""
    # Reserve the smallest possible frame for every remaining record.
    minimum = HEADER.size + OP.size
    budget -= count * minimum
    if budget < 0:
        raise ValueError("snapshot exceeds maxmemory")
    seen: set[bytes] = set()
    for number in range(1, count + 1):
        seq, effects = await read_record(reader, snapshot_budget=minimum + budget)
        if seq != number or not effects or len(effects) != 1:
            raise ValueError("invalid snapshot record")
        key, value = effects[0]
        if value is None or key in seen:
            raise ValueError("invalid snapshot key")
        budget -= len(key) + len(value.data)
        seen.add(key)
        yield effects
        if number % 128 == 0:
            await asyncio.sleep(0)
    if await read_record(reader, snapshot_budget=0) != (target, None):
        raise ValueError("invalid snapshot marker")
