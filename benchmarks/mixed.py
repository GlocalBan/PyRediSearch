"""Fixed-rate GET probes alongside pipelined search and an optional AOF rewrite."""

import argparse
import asyncio
import json
import platform
import tempfile
from collections.abc import Callable
from pathlib import Path
from time import perf_counter_ns, sleep

from redis import Redis

from benchmarks.run import server, stats
from pyredisearch.protocol.resp import array, bulk, encode, integer

GET_NS = 2_000_000
BURST_NS = 250_000_000
DEPTH = 16


def populate(client: Redis, size: int) -> None:
    client.set("probe", "ready")
    for first in range(0, size, 128):
        with client.pipeline(transaction=False) as pipe:
            send: Callable[..., object] = pipe.execute_command
            for i in range(first, min(first + 128, size)):
                prefix = "mây hiếm " if i % 100 == 0 else "mây khác "
                send("FT.ADD", f"d{i:05d}", prefix + "tin " * (6 if i % 2 == 0 else 62))
            if any(reply != b"OK" for reply in pipe.execute()):
                raise RuntimeError("corpus rejected")
    search: Callable[..., object] = client.execute_command
    for term, hits in (("mây", size), ("hiếm", size // 100)):
        assert search("FT.SEARCH", term, "LIMIT", 0, 1) == [hits, b"d00000"]
    assert client.get("probe") == b"ready"


async def paced(
    port: int, start: int, period: int, count: int, request: bytes, expected: bytes
) -> dict[str, float]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    late: list[int] = []
    samples: list[int] = []

    async def send() -> None:
        for i in range(count):
            due = start + period * i
            wait = due - perf_counter_ns()
            if wait > 0:
                await asyncio.sleep(wait / 1e9)
            late.append(perf_counter_ns() - due)
            writer.write(request)
            await writer.drain()

    try:
        # Keep sending when replies stall. Queueing time belongs in the measurement.
        async with asyncio.TaskGroup() as group:
            group.create_task(send())
            for i in range(count):
                reply = await reader.readexactly(len(expected))
                samples.append(perf_counter_ns() - (start + period * i))
                if reply != expected:
                    raise RuntimeError("unexpected reply to scheduled request")
    finally:
        writer.close()
        await writer.wait_closed()
    return {"samples": count, "send_p99_ms": stats(late)["p99_ms"], **stats(samples)}


async def measure(port: int, bursts: int, term: str, hits: int, rewrite: bool) -> dict[str, object]:
    start = perf_counter_ns() + 50_000_000
    probes = bursts * BURST_NS // GET_NS
    async with asyncio.timeout(30), asyncio.TaskGroup() as group:
        get = group.create_task(
            paced(port, start, GET_NS, probes, encode((b"GET", b"probe")), bulk(b"ready"))
        )
        if term:
            query = encode((b"FT.SEARCH", term.encode(), b"LIMIT", b"0", b"1"))
            result = array((integer(hits), bulk(b"d00000")))
            search = group.create_task(
                paced(port, start, BURST_NS, bursts, query * DEPTH, result * DEPTH)
            )
        if rewrite:
            group.create_task(
                paced(
                    port,
                    start + bursts * BURST_NS // 2 - 5_000_000,
                    0,
                    1,
                    encode((b"BGREWRITEAOF",)),
                    b"+Background append only file rewriting started\r\n",
                )
            )
    return {
        "term": term,
        "hits": hits,
        "rewrite": rewrite,
        "get": get.result(),
        "search_batch": search.result() if term else None,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("runs must be positive")
    size, bursts = (1000, 2) if args.quick else (20000, 8)
    cases = (
        ("", 0, False),
        ("hiếm", size // 100, False),
        ("mây", size, False),
        ("mây", size, True),
    )
    results: list[dict[str, object]] = []
    with tempfile.TemporaryDirectory() as root:
        for run in range(1, args.runs + 1):
            with (
                server(Path(root) / f"log-{run}", "everysec") as (port, _, _),
                Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=10) as client,
            ):
                populate(client, size)
                for term, hits, rewrite in cases:
                    row = asyncio.run(measure(port, bursts, term, hits, rewrite))
                    results.append({"run": run, **row})
                for _ in range(500):
                    info = client.info()
                    if info["aof_rewrite_status"] != "running":
                        break
                    sleep(0.01)
                if info["aof_rewrite_status"] != "ok" or info["aof_failed"]:
                    raise RuntimeError("AOF rewrite did not finish successfully")
    report = {
        "python": platform.python_version(),
        "documents": size,
        "fsync": "everysec",
        "get_interval_ms": GET_NS / 1e6,
        "burst_interval_ms": BURST_NS / 1e6,
        "search_pipeline": DEPTH,
        "results": results,
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
