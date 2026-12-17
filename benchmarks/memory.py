"""Measure retained Python allocations with an explicit empty-state invariant."""

import gc
import tracemalloc

from pyredisearch.storage.store import Store, Value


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


if __name__ == "__main__":
    main()
