"""Sequenced envelopes for snapshot and delta records. The AOF codec stays unchanged."""

import asyncio
import struct
import zlib

from pyredisearch.persistence.codec import HEADER, decode, unpack_header
from pyredisearch.storage.store import Effects

HELLO = b"+PYRSYNC1\r\n"
HELLO2 = b"+PYRSYNC2\r\n"
END = bytes(HEADER.size)
OFFSET = struct.Struct("!Q")
MANIFEST = struct.Struct("!B16sQQ")
CRC = struct.Struct("!I")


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


async def read_record(reader: asyncio.StreamReader) -> tuple[int, Effects | None]:
    async with asyncio.timeout(6):
        (seq,) = OFFSET.unpack(await reader.readexactly(OFFSET.size))
        raw = await reader.readexactly(HEADER.size)
        if raw == END:
            return seq, None
        length, crc = unpack_header(raw)
        data = await reader.readexactly(length)
    return seq, decode(data, crc)
