"""Portable, checksummed effect frames shared by journal and replica transport."""

import struct
import zlib

from pyredisearch.protocol.resp import MAX_BULK
from pyredisearch.storage.store import Effects, Value

MAGIC = b"PYRAOF\x01\n"
HEADER = struct.Struct("!III")
OP = struct.Struct("!BIIQ")
MAX_RECORD = 64 << 20
MASK = 0xFFFFFFFF


class CorruptLog(ValueError):
    pass


def encode(effects: Effects) -> bytes:
    # Snapshot rows and most writes carry one value. Checksum the immutable
    # body in place, then copy it only once into the final wire frame.
    if len(effects) == 1:
        key, value = effects[0]
        if value is not None:
            data = value.data
            prefix = OP.pack(2 if value.doc else 1, len(key), len(data), value.until) + key
            n = len(prefix) + len(data)
            if n > MAX_RECORD:
                raise ValueError("invalid record size")
            crc = zlib.crc32(data, zlib.crc32(prefix))
            return b"".join((HEADER.pack(n, n ^ MASK, crc), prefix, data))

    # Coalesce small effects (including LRU tombstones), but reference large
    # immutable values directly until the final join.
    parts: list[bytes | bytearray] = []
    out = bytearray()
    for key, value in effects:
        if value is None:
            out.extend(OP.pack(0, len(key), 0, 0))
        else:
            out.extend(OP.pack(2 if value.doc else 1, len(key), len(value.data), value.until))
        out.extend(key)
        if value is not None:
            if len(value.data) >= 64 << 10:
                parts.extend((out, value.data))
                out = bytearray()
            else:
                out.extend(value.data)
    if parts:
        if out:
            parts.append(out)
        n = sum(map(len, parts))
        if n > MAX_RECORD:
            raise ValueError("invalid record size")
        crc = 0
        for part in parts:
            crc = zlib.crc32(part, crc)
        parts.insert(0, HEADER.pack(n, n ^ MASK, crc))
        return b"".join(parts)
    n = len(out)
    if not 0 < n <= MAX_RECORD:
        raise ValueError("invalid record size")
    return HEADER.pack(n, n ^ MASK, zlib.crc32(out)) + out


def unpack_header(raw: bytes) -> tuple[int, int]:
    n, inverse, crc = HEADER.unpack(raw)
    if not 0 < n <= MAX_RECORD or inverse != n ^ MASK:
        raise CorruptLog("invalid frame header")
    return n, crc


def decode(payload: bytes, crc: int) -> Effects:
    if not payload or zlib.crc32(payload) != crc:
        raise CorruptLog("CRC mismatch")
    effects: list[tuple[bytes, Value | None]] = []
    pos = 0
    while pos < len(payload):
        if len(payload) - pos < OP.size:
            raise CorruptLog("incomplete effect")
        kind, size, length, deadline = OP.unpack_from(payload, pos)
        pos += OP.size
        if (
            kind > 2
            or size > 1024
            or length > MAX_BULK
            or deadline >= 1 << 63
            or (kind == 0 and (length or deadline))
            or pos + size + length > len(payload)
        ):
            raise CorruptLog("invalid effect")
        key = payload[pos : pos + size]
        pos += size
        value = Value(payload[pos : pos + length], kind == 2, deadline) if kind else None
        effects.append((key, value))
        pos += length
    if len(effects) > 1 and len(dict(effects)) != len(effects):
        raise CorruptLog("duplicate key in effect frame")
    return tuple(effects)
