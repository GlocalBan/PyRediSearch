"""Measure decode + apply of repeated absolute deadlines on indexed documents."""

import argparse
import json
from io import BytesIO
from time import perf_counter_ns

from pyredisearch.persistence.codec import HEADER, MAGIC, decode, encode, unpack_header
from pyredisearch.persistence.disk import replay
from pyredisearch.storage.store import Store, Value


def measure(words: int, updates: int, replica: bool) -> dict[str, int | float | str]:
    body = " ".join(f"dữliệu{i}" for i in range(words)).encode()
    store = Store(clock=lambda: 1)
    store.put(b"page", Value(body, True), replay=True)
    frames = [encode(((b"page", Value(body, True, i + 2)),)) for i in range(updates)]
    start = perf_counter_ns()
    for frame in frames:
        _, crc = unpack_header(frame[: HEADER.size])
        store.apply(decode(frame[HEADER.size :], crc), check_budget=replica)
    elapsed = perf_counter_ns() - start
    if store.get(b"page") != Value(body, True, updates + 1) or len(store.index.postings) != words:
        raise AssertionError("unexpected replay state")
    store.expire_due(now=updates + 1)
    if store.used or store.index.docs or store.index.postings or store.timers:
        raise AssertionError("expired document retained")
    return {
        "mode": "replica" if replica else "aof",
        "words": words,
        "updates": updates,
        "bytes_per_frame": len(frames[0]),
        "us_per_frame": round(elapsed / (updates * 1000), 3),
    }


def expired_replay(words: int, updates: int) -> dict[str, int | float | str]:
    body = " ".join(f"dữliệu{i}" for i in range(words)).encode()
    stream = BytesIO(
        MAGIC + b"".join(encode(((b"page", Value(body, True, i + 1)),)) for i in range(updates))
    )
    store = Store(clock=lambda: updates + 1)
    start = perf_counter_ns()
    length = replay(stream, store, repair=False)
    elapsed = perf_counter_ns() - start
    if store.used or store.nodes or store.index.docs or store.index.postings or store.timers:
        raise AssertionError("expired document retained")
    return {
        "mode": "expired-aof",
        "words": words,
        "updates": updates,
        "bytes_per_frame": (length - len(MAGIC)) // updates,
        "us_per_frame": round(elapsed / (updates * 1000), 3),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--quick", action="store_true")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("runs must be positive")
    words = 32 if args.quick else 512
    for _ in range(args.runs):
        for replica in (True, False):
            print(json.dumps(measure(words, 256, replica)), flush=True)
        print(json.dumps(expired_replay(words, 1024)), flush=True)


if __name__ == "__main__":
    main()
