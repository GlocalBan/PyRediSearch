"""Measure traced allocations still alive after large overwrites on idle connections."""

import asyncio
import gc
import json
import tempfile
import tracemalloc
from pathlib import Path

from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import MAX_BULK, OK, Parser, encode
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server


async def measure(aof: Path | None) -> dict[str, int | bool]:
    server = Server(Database(journal=Journal(aof, "no") if aof else None))
    port = await server.start()
    peers: list[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = []
    try:
        for _ in range(24):
            peers.append(await asyncio.open_connection("127.0.0.1", port))
        wire = encode((b"SET", b"same", b"a" * MAX_BULK))
        tracemalloc.start()
        gc.collect()
        base = tracemalloc.get_traced_memory()[0]
        async with asyncio.timeout(30):
            for reader, writer in peers:
                writer.write(wire)
                await writer.drain()
                if await reader.readexactly(len(OK)) != OK:
                    raise RuntimeError("overwrite failed")
        await asyncio.sleep(0.1)
        gc.collect()
        current, peak = tracemalloc.get_traced_memory()
        return {
            "aof": aof is not None,
            "clients": len(peers),
            "logical_bytes": server.db.store.used,
            "retained_bytes": current - base,
            "peak_bytes": peak - base,
        }
    finally:
        tracemalloc.stop()
        for _, writer in peers:
            writer.close()
        await server.close()


def measure_partial() -> dict[str, int | str]:
    """Hold complete arguments while waiting for the last bulk of each request."""
    wire = encode((b"SET", b"k" * 1024, b"x" * MAX_BULK, b"GET")).removesuffix(b"$3\r\nGET\r\n")
    tracemalloc.start()
    try:
        clients = [Parser() for _ in range(24)]
        for client in clients:
            for pos in range(0, len(wire), 65536):
                client.feed(wire[pos : pos + 65536])
                if client.pop() is not None or not client.compact():
                    raise RuntimeError("lost partial request")
        current, peak = tracemalloc.get_traced_memory()
        return {
            "workload": "partial",
            "clients": len(clients),
            "retained_bytes": current,
            "peak_bytes": peak,
        }
    finally:
        tracemalloc.stop()


def main() -> None:
    print(json.dumps(measure_partial()))
    with tempfile.TemporaryDirectory() as tmp:
        for path in (None, Path(tmp) / "idle.aof"):
            print(json.dumps(asyncio.run(measure(path))))


if __name__ == "__main__":
    main()
