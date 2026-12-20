"""Check retained allocations and measure sparse TTL heap rebuilds."""

import asyncio
import gc
import random
import string
import tracemalloc
from statistics import median
from time import perf_counter_ns

from pyredisearch.persistence.codec import encode
from pyredisearch.protocol.resp import MAX_BULK
from pyredisearch.protocol.sync import OFFSET, manifest
from pyredisearch.search.index import Trie
from pyredisearch.server.commands import Database
from pyredisearch.storage.store import Store, Value


def sparse_expiry() -> None:
    store = Store(clock=lambda: 0)
    for i in range(100_000):
        store.put(str(i).encode(), Value(b"v"), replay=True)
    samples: list[int] = []
    # One initial timer and 100 cycles of 66 renewals at the current threshold.
    for deadline in range(1, 6602):
        size = len(store.timers)
        start = perf_counter_ns()
        updated = store.expire(b"0", deadline)
        elapsed = perf_counter_ns() - start
        assert updated
        if len(store.timers) < size:
            samples.append(elapsed)
    assert store.get(b"0") == Value(b"v", until=6601) and samples
    print(f"keys=100000 timed=1 rebuilds={len(samples)} median_us={median(samples) / 1000:.2f}")


async def interrupted_snapshots() -> None:
    """Drop the link immediately before the end marker of twelve 4 MiB images."""
    db = Database()
    wire = manifest(False, bytes(16), 0, 4) + b"".join(
        OFFSET.pack(i) + encode(((bytes([i]), Value(b"x" * MAX_BULK)),)) for i in range(1, 5)
    )
    gc.collect()
    tracemalloc.start()
    try:
        for _ in range(12):
            reader = asyncio.StreamReader()
            reader.feed_data(wire)
            reader.feed_eof()
            try:
                await db.replication._receive(reader)
            except asyncio.IncompleteReadError:
                assert not db.store.nodes and not db.replication.online
            else:
                raise AssertionError("incomplete snapshot accepted")
        current, peak = tracemalloc.get_traced_memory()
        gc.collect()
        after = tracemalloc.get_traced_memory()[0]
        print(f"cuts=12 retained_bytes={current} peak_bytes={peak} after_gc_bytes={after}")
    finally:
        tracemalloc.stop()


def trie_memory() -> None:
    rng = random.Random(1234)
    for shared in (True, False):
        # The index already owns each term. Trace only additional trie allocations.
        words = [
            f"tìmkiếm{i}" if shared else "".join(rng.choices(string.ascii_lowercase, k=16))
            for i in range(40_000)
        ]
        gc.collect()
        tracemalloc.start()
        try:
            trie = Trie()
            for word in words:
                trie.insert(word)
            retained, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert list(trie.words()) == sorted(words)
        for word in words:
            trie.remove(word)
        assert not trie.children
        print(f"terms={len(words)} shared={shared} trie_bytes={retained} peak_bytes={peak}")


def document_memory() -> None:
    """Include values, LRU nodes, vocabulary and both directions of the index."""
    for case, count in (("short", 50_000), ("shared", 10_000), ("unique", 1_200)):
        store = Store()
        gc.collect()
        tracemalloc.start()
        try:
            for i in range(count):
                if case == "short":
                    body = f"dữ liệu đám mây mã{i % 1000}"
                elif case == "shared":
                    body = "tìm kiếm tiếng việt dữ liệu " + " ".join(
                        f"thuật{(i + j) % 128}" for j in range(32)
                    )
                else:
                    body = " ".join(f"chỉmục{i}t{j}" for j in range(64))
                store.put(i.to_bytes(4), Value(body.encode(), True), replay=True)
            retained = tracemalloc.get_traced_memory()[0]
        finally:
            tracemalloc.stop()
        copies = len({id(word) for words in store.index.docs.values() for word in words})
        print(
            f"case={case} documents={count} terms={len(store.index.postings)} "
            f"spellings={copies} retained_bytes={retained} logical_bytes={store.used}"
        )


def frame_memory() -> None:
    effects = ((b"key", Value(b"x" * MAX_BULK)),)
    tracemalloc.start()
    try:
        frame = encode(effects)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    print(f"single_value_bytes={MAX_BULK} frame_bytes={len(frame)} peak_bytes={peak}")


def main() -> None:
    frame_memory()
    trie_memory()
    document_memory()
    asyncio.run(interrupted_snapshots())
    s = Store()
    tracemalloc.start()
    for cycle in range(4):
        for i in range(2500):
            s.put(str(i).encode(), Value(f"alpha index{cycle}k{i}".encode(), True))
            s.changes.clear()
        for key in tuple(s.nodes):
            s.delete(key)
            s.changes.clear()
        gc.collect()
        assert not s.index.docs and not s.index.postings and not s.index.trie.children
        assert s.used == s.index.total == 0
        current = tracemalloc.take_snapshot()
        if not cycle:
            baseline = current
        else:
            delta = sum(stat.size_diff for stat in current.compare_to(baseline, "lineno"))
            print(f"cycle={cycle + 1} keys=0 terms=0 live_bytes_delta_vs_first={delta}")
    tracemalloc.stop()
    sparse_expiry()


if __name__ == "__main__":
    main()
