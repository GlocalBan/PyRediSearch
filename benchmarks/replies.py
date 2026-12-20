"""Measure peak traced memory for a large EXEC while checking the RESP stream."""

import asyncio
import gc
import json
import tracemalloc

from pyredisearch.protocol.resp import MAX_BULK, OK, encode
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Value


async def measure() -> dict[str, int]:
    db = Database()
    data = bytes(range(256)) * (MAX_BULK // 256)
    db.store.put(b"k", Value(data), replay=True)
    server = Server(db)
    port = await server.start()
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    wire = (
        encode((b"MULTI",))
        + encode((b"MGET", b"k", b"k")) * 16
        + encode((b"EXEC",))
        + encode((b"QUIT",))
    )
    try:
        gc.collect()
        tracemalloc.start()
        async with asyncio.timeout(15):
            writer.write(wire)
            prefix = OK + b"+QUEUED\r\n" * 16 + b"*16\r\n"
            if await reader.readexactly(len(prefix)) != prefix:
                raise RuntimeError("wrong transaction header")
            for _ in range(16):
                if await reader.readline() != b"*2\r\n":
                    raise RuntimeError("wrong nested array")
                for _ in range(2):
                    if await reader.readline() != b"$%d\r\n" % MAX_BULK:
                        raise RuntimeError("wrong bulk header")
                    for start in range(0, MAX_BULK, 65536):
                        if await reader.readexactly(65536) != data[start : start + 65536]:
                            raise RuntimeError("incorrect data")
                    if await reader.readexactly(2) != b"\r\n":
                        raise RuntimeError("missing bulk terminator")
            if await reader.read() != OK:
                raise RuntimeError("lost pipelined reply")
        current, peak = tracemalloc.get_traced_memory()
        return {"payload_bytes": 32 * MAX_BULK, "peak_bytes": peak, "live_bytes": current}
    finally:
        tracemalloc.stop()
        writer.close()
        await writer.wait_closed()
        await server.close()


if __name__ == "__main__":
    for _ in range(3):
        print(json.dumps(asyncio.run(measure())))
