"""Fixed-rate GET probes sharing the event loop with wide BM25 queries."""

import asyncio
import hashlib
import json
import tempfile
from collections.abc import Callable
from pathlib import Path
from time import perf_counter_ns

from redis import Redis

from benchmarks.mixed import GET_NS, paced
from benchmarks.run import server
from pyredisearch.protocol.resp import array, bulk, encode, integer

SIZE = 20_000
CASES = {
    "single": "base",
    "dense": " OR ".join(f"shared{i}" for i in range(12)),
    "mixed": "base OR " + " OR ".join(f"rare{i}" for i in range(20)),
    "disjoint": " OR ".join(f"tag{i}" for i in range(20)),
    "complement": "NOT missing OR rare1 OR rare2 OR rare3",
}


def populate(client: Redis) -> None:
    client.set("probe", "ready")
    shared = " ".join(f"shared{i}" for i in range(12))
    for j in range(0, SIZE, 125):
        with client.pipeline(transaction=False) as pipe:
            send: Callable[..., object] = pipe.execute_command
            for i in range(j, min(j + 125, SIZE)):
                send("FT.ADD", f"d{i:06}", f"base {shared} tag{i % 20} rare{i % 1000}")
            if any(reply != b"OK" for reply in pipe.execute()):
                raise RuntimeError("corpus rejected")


async def measure(port: int, query: str, expected: bytes) -> dict[str, object]:
    wire = encode((b"FT.SEARCH", query.encode(), b"WITHSCORES", b"LIMIT", b"0", b"10"))
    start = perf_counter_ns() + 50_000_000
    async with asyncio.timeout(20):
        get, search = await asyncio.gather(
            paced(port, start, GET_NS, 1000, encode((b"GET", b"probe")), bulk(b"ready")),
            paced(port, start, 200_000_000, 10, wire, expected),
        )
    return {"get": get, "search": search}


def main() -> None:
    with (
        tempfile.TemporaryDirectory() as temp,
        server(Path(temp) / "log", "everysec") as (port, _, _),
        Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=8) as client,
    ):
        populate(client)
        call: Callable[..., list[bytes]] = client.execute_command
        for label, query in CASES.items():
            reply = call("FT.SEARCH", query, "WITHSCORES", "LIMIT", 0, 10)
            if int(reply[0]) != SIZE or len(reply) != 21:
                raise RuntimeError("unexpected result count")
            expected = array([integer(SIZE), *map(bulk, reply[1:])])
            digest = hashlib.sha256(repr(reply).encode()).hexdigest()
            data = asyncio.run(measure(port, query, expected))
            print(json.dumps({"case": label, "hash": digest, **data}), flush=True)


if __name__ == "__main__":
    main()
