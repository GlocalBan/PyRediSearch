"""Check retained allocations and measure sparse TTL heap rebuilds."""

import gc
import tracemalloc
from statistics import median
from time import perf_counter_ns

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


def main() -> None:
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
