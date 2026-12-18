"""Measure nested negation and controls on the same 50k-document search fixture."""

import hashlib
import json
import tempfile
from collections.abc import Callable
from pathlib import Path
from time import perf_counter_ns

from redis import Redis

from benchmarks.run import search, server, stats

CASES = [
    ("NOT NOT code17", 50),
    ("NOT (NOT code17 AND NOT topic8)", 550),
    ("NOT topic7 AND NOT topic8", 49000),
    ("code17 OR NOT python", 50),
    ("code17 AND NOT (NOT topic17 OR topic7)", 50),
    ("NOT python", 0),
    ("topic7 AND dữ NOT mạng OR topic8", 500),
    ("NOT NOT code17 OR NOT NOT code23 OR NOT NOT code41", 150),
    ("NOT missing", 50000),
    ("code17 OR code23 OR code41", 150),
]


def measure(client: Redis, query: str, hits: int) -> dict[str, object]:
    call: Callable[..., list[object]] = client.execute_command
    samples = []
    digest = hashlib.sha256()
    for i in range(130):
        start = perf_counter_ns()
        result = call("FT.SEARCH", query, "WITHSCORES", "LIMIT", 0, 10)
        elapsed = perf_counter_ns() - start
        if result[0] != hits:
            raise RuntimeError(f"incorrect hit count for {query}")
        if i >= 10:
            samples.append(elapsed)
        digest.update(repr(result).encode())
    # Include the remaining reachable ranks in the signature, outside the timed window.
    for offset in range(0, min(1000, hits), 100):
        page = call("FT.SEARCH", query, "WITHSCORES", "LIMIT", offset, 100)
        digest.update(repr(page).encode())
    return {"q": query, "n": hits, "sha": digest.hexdigest(), **stats(samples)}


def main() -> None:
    with (
        tempfile.TemporaryDirectory() as temp,
        server(Path(temp) / "log", "everysec") as (port, _, _),
    ):
        search(port, 50000, 3)
        with Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=10) as client:
            for query, hits in CASES:
                print(json.dumps(measure(client, query, hits), ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
