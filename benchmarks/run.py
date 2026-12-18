"""Run a private loopback server per workload. JSON only on stdout."""

import argparse
import asyncio
import json
import math
import os
import platform
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from time import perf_counter, perf_counter_ns

from redis import Redis

from pyredisearch.persistence.codec import MAGIC
from pyredisearch.persistence.codec import encode as record
from pyredisearch.protocol.resp import OK, bulk, encode
from pyredisearch.storage.store import Value


@contextmanager
def server(path: Path, mode: str) -> Iterator[tuple[int, float, int]]:
    start = perf_counter()
    proc = subprocess.Popen(
        [sys.executable, "-m", "pyredisearch", "--port", "0", "--aof", str(path), "--fsync", mode],
        stdout=subprocess.PIPE,
    )
    try:
        assert proc.stdout
        ready = proc.stdout.readline()
        if not ready.startswith(b"READY "):
            raise RuntimeError("server failed to start")
        yield int(ready.split()[2]), perf_counter() - start, proc.pid
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
        finally:
            if proc.stdout:
                proc.stdout.close()
    if proc.returncode:
        raise RuntimeError(f"server exited with status {proc.returncode}")


def stats(ns: list[int]) -> dict[str, float]:
    ns.sort()
    return {f"p{q}_ms": round(ns[math.ceil(q * len(ns) / 100) - 1] / 1e6, 4) for q in (50, 95, 99)}


async def load(port: int, clients: int, depth: int, per_client: int) -> dict[str, object]:
    ready = asyncio.Barrier(clients + 1)
    samples: list[int] = []
    batches = max(1, per_client // depth)

    async def worker(n: int) -> None:
        rd, wr = await asyncio.open_connection("127.0.0.1", port)
        try:
            v = b"v" * 32
            keys = [f"c{n}:k{i}".encode() for i in range(128)]
            wr.write(b"".join(encode((b"SET", k, v)) for k in keys))
            assert await rd.readexactly(len(OK) * len(keys)) == OK * len(keys)
            scripts: list[tuple[bytes, bytes]] = []
            for batch in range(128):
                frames = bytearray()
                expected = bytearray()
                for j in range(depth):
                    idx = batch * depth + j
                    key = keys[(idx // 2) % 128]
                    if idx % 2:
                        frames.extend(encode((b"GET", key)))
                        expected.extend(bulk(v))
                    else:
                        frames.extend(encode((b"SET", key, v)))
                        expected.extend(OK)
                scripts.append((bytes(frames), bytes(expected)))
            for wire, expected_reply in scripts[:8]:
                wr.write(wire)
                assert await rd.readexactly(len(expected_reply)) == expected_reply
            await ready.wait()
            for batch in range(batches):
                wire, expected_reply = scripts[batch % 128]
                t0 = perf_counter_ns()
                wr.write(wire)
                await wr.drain()
                answer = await rd.readexactly(len(expected_reply))
                elapsed = perf_counter_ns() - t0
                if answer != expected_reply:
                    raise RuntimeError("incorrect pipeline reply")
                samples.append(elapsed)
        finally:
            wr.close()
            await wr.wait_closed()

    async with asyncio.TaskGroup() as group:
        for n in range(clients):
            group.create_task(worker(n))
        await ready.wait()
        start = perf_counter()
    elapsed = perf_counter() - start
    return {
        "clients": clients,
        "pipeline": depth,
        "batches": len(samples),
        "ops": len(samples) * depth,
        "ops_s": round(len(samples) * depth / elapsed),
        **stats(samples),
    }


def search(port: int, size: int, rounds: int) -> dict[str, object]:
    with Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=20) as r:
        call: Callable[..., list[object]] = r.execute_command
        for first in range(0, size, 128):
            with r.pipeline(transaction=False) as pipe:
                send: Callable[..., object] = pipe.execute_command
                for i in range(first, min(first + 128, size)):
                    words = (
                        "tìm kiếm dữ liệu python" if i % 2 == 0 else "ứng dụng dữ liệu mạng python"
                    )
                    send(
                        "FT.ADD", f"d{i:05d}", f"{words} topic{i % 100} code{i % 1000} part{i % 23}"
                    )
                if any(item != b"OK" for item in pipe.execute()):
                    raise RuntimeError("corpus rejected")
        out: dict[str, object] = {"documents": size, "clients": 1}
        for label, query, hits in [
            ("rare", "code17", size // 1000),
            ("boolean", "topic7 AND dữ NOT mạng OR topic8", size // 100),
            ("common", "python", size),
        ]:
            times = []
            for i in range(rounds + 10):
                start = perf_counter_ns()
                result = call("FT.SEARCH", query, "WITHSCORES", "LIMIT", 0, 10)
                elapsed = perf_counter_ns() - start
                if result[0] != hits:
                    raise RuntimeError(f"incorrect hit count {result[0]} vs {hits}")
                if i >= 10:
                    times.append(elapsed)
            out[label] = {"query": query, "hits": hits, "samples": len(times), **stats(times)}
        info = r.info()
        out.update({"peak_rss_bytes": info["peak_rss_bytes"], "logical_bytes": info["used_memory"]})
        return out


def replay(path: Path, n: int, runs: int) -> list[float]:
    with path.open("wb") as stream:
        stream.write(MAGIC)
        for i in range(n):
            stream.write(record(((str(i).encode(), Value(b"x" * 32)),)))
    times = []
    for _ in range(runs):
        with (
            server(path, "always") as (port, elapsed, _),
            Redis(host="127.0.0.1", port=port, protocol=2) as r,
        ):
            assert r.dbsize() == n
            assert r.get(str(n - 1)) == b"x" * 32
            times.append(round(elapsed, 4))
    return times


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--fsync", choices=["everysec", "always", "no"], default="everysec")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("runs must be positive")
    size = 1000 if args.quick else 50000
    n = 1000 if args.quick else 100000
    kv: list[dict[str, object]] = []
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        for run in range(args.runs):
            for depth in (1, 4, 16):
                with server(root / f"kv{run}-{depth}", args.fsync) as (port, _, _):
                    result = asyncio.run(load(port, 50, depth, 64 if args.quick else 1024))
                    with Redis(host="127.0.0.1", port=port, protocol=2) as client:
                        result["peak_rss_bytes"] = client.info()["peak_rss_bytes"]
                    result["run"] = run + 1
                    kv.append(result)
        with server(root / "search", args.fsync) as (port, _, _):
            queries = search(port, size, 10 if args.quick else 120)
        recovery = replay(root / "replay", n, args.runs)
    print(
        json.dumps(
            {
                "python": platform.python_version(),
                "os": platform.system(),
                "arch": platform.machine(),
                "visible_cpus": os.process_cpu_count(),
                "fsync": args.fsync,
                "kv": kv,
                "search": queries,
                "replay_records": n,
                "startup_seconds": recovery,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
