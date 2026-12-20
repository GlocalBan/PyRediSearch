"""Verify single-term pages against full BM25 sorting and measure index-only latency."""

import json
import math
from statistics import median
from time import perf_counter_ns

from pyredisearch.storage.store import Store, Value


def measure(size: int = 20_000) -> None:
    store = Store()
    index = store.index
    for i in range(size):
        text = "base " + "other " * (i % 9) + ("rare" if i % 100 == 0 else "sample")
        store.put(str(i).encode(), Value(text.encode(), True), replay=True)
    scale = 0.9 * size / index.total
    for term in ("base", "sample", "other", "rare"):
        query = term.encode()
        posting = index.postings[term]
        df = len(posting)
        weight = math.log1p((size - df + 0.5) / (df + 0.5)) * 2.2
        scores = sorted(
            (-weight * tf / (tf + (0.3 + scale * index.lengths[key])), key)
            for key, tf in posting.items()
        )
        for offset, count in [(0, 0), (0, 10), (90, 10), (900, 100)]:
            expected = [(key, -score) for score, key in scores[offset : offset + count]]
            if index.search(query, offset, count) != (df, expected):
                raise AssertionError("ranked page or score mismatch")
        report: dict[str, int | str | float] = {"term": term, "df": df}
        for count in (0, 10):
            samples = []
            for _ in range(100):
                start = perf_counter_ns()
                index.search(query, 0, count)
                samples.append(perf_counter_ns() - start)
            report[f"top_{count}_us"] = round(median(samples) / 1000, 3)
        print(json.dumps(report))


if __name__ == "__main__":
    measure()
