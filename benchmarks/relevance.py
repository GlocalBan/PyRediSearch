"""Compare single-field BM25 with offline Vietnamese ranking experiments."""

import json
import math
from itertools import pairwise, product
from statistics import mean
from unicodedata import combining, normalize

from benchmarks.vietnamese import AMBIGUOUS, DOCUMENTS, TOPICS
from pyredisearch.search.query import analyze
from pyredisearch.storage.store import Store, Value


def plain(s: str) -> str:
    # Independent reference for this all-Vietnamese corpus.
    return "".join(c for c in normalize("NFD", s.casefold()) if not combining(c)).replace("đ", "d")


def metrics(results: list[str], labels: dict[str, int]) -> tuple[float, float]:
    if len(set(results)) != len(results) or not labels or min(labels.values()) <= 0:
        raise ValueError("expected unique results and nonempty positive judgments")

    def dcg(grades: list[int]) -> float:
        return sum((2**g - 1) / math.log2(i + 2) for i, g in enumerate(grades[:10]))

    top = results[:10]
    ideal = dcg(sorted(labels.values(), reverse=True))
    ndcg = dcg([labels.get(key, 0) for key in top]) / ideal
    return ndcg, len(labels.keys() & top) / len(labels)


def corpus(fold: bool) -> Store:
    store = Store()
    for key, (title, body) in DOCUMENTS.items():
        data = f"{title} {body}"
        store.put(key.encode(), Value((plain(data) if fold else data).encode(), True))
    return store


def phrase_fraction(key: str, query: str) -> float:
    # Count adjacent query pairs within a field, never across the title boundary.
    pairs = set(pairwise(query.casefold().split()))
    if not pairs:
        return 0.0
    found = {p for field in DOCUMENTS[key] for p in pairwise(field.casefold().split())}
    return len(found & pairs) / len(pairs)


def bm25f(store: Store, query: str) -> dict[str, float]:
    words = analyze(query.encode())
    scores = {key: 0.0 for key in DOCUMENTS}
    n = len(DOCUMENTS)
    fields = [
        [analyze(field.encode()) for field in column]
        for column in zip(*DOCUMENTS.values(), strict=True)
    ]
    averages = [mean(row.total() for row in field) for field in fields]
    for word in sorted(words):
        df = len(store.index.postings.get(word, {}))
        idf = math.log1p((n - df + 0.5) / (df + 0.5))
        for i, key in enumerate(DOCUMENTS):
            tf = sum(
                weight * field[i][word] / (0.25 + 0.75 * field[i].total() / avg)
                for field, avg, weight in zip(fields, averages, (2, 1), strict=True)
            )
            scores[key] += idf * 2.2 * tf / (1.2 + tf)
    return scores


def partial_queries() -> dict[str, dict[str, int]]:
    """Vary complete syllables, excluding both extremes already evaluated."""
    cases: dict[str, dict[str, int]] = {}
    for topic, labels in TOPICS.items():
        extremes = (topic, plain(topic))
        choices = [(word, plain(word)) for word in topic.split()]
        for words in product(*choices):
            query = " ".join(words)
            if query in extremes:
                continue
            if cases.setdefault(query, labels) != labels:
                raise ValueError("conflicting partial query judgments")
    return cases


def relaxed(store: Store, query: str) -> list[str]:
    """Offline top ten for the benchmark's plain word sequences, not query DSL."""
    words = query.split()
    tiers = [query]
    if len(words) > 1:
        tiers.append(" OR ".join(words))
    found: dict[bytes, None] = {}
    for expression in tiers:
        for fold in (False, True):
            _, hits = store.index.search(expression.encode(), noaccents=fold)
            for key, _ in hits:
                found[key] = None
                if len(found) == 10:
                    return [item.decode() for item in found]
    return [item.decode() for item in found]


def rank(store: Store, query: str, mode: str) -> list[str]:
    if mode == "relaxed":
        return relaxed(store, query)
    if mode == "folded":
        query = plain(query)
    _, hits = store.index.search(query.encode(), count=len(DOCUMENTS))
    if mode in {"exact", "folded"}:
        return [key.decode() for key, _ in hits]
    scores = {key.decode(): score for key, score in hits}
    if mode == "pairs":
        for key in scores:
            scores[key] *= 1 + phrase_fraction(key, query)
    elif mode == "bm25f":
        field_scores = bm25f(store, query)
        scores = {key: field_scores[key] for key in scores}
    return sorted(scores, key=lambda key: (-scores[key], key))


def evaluate() -> dict[str, dict[str, dict[str, float]]]:
    groups = {
        "accented": TOPICS,
        "plain": {plain(q): labels for q, labels in TOPICS.items()},
        "ambiguous": AMBIGUOUS,
        "partial": partial_queries(),
    }
    if len(groups["plain"]) != len(TOPICS):
        raise ValueError("multiple intents collapsed to one plain query")
    report: dict[str, dict[str, dict[str, float]]] = {}
    for mode in ("exact", "pairs", "bm25f", "folded", "relaxed"):
        store = corpus(mode == "folded")
        report[mode] = {}
        for group, cases in groups.items():
            values = [metrics(rank(store, q, mode), labels) for q, labels in cases.items()]
            report[mode][group] = {
                "ndcg": round(mean(v[0] for v in values), 4),
                "recall": round(mean(v[1] for v in values), 4),
            }
    return report


if __name__ == "__main__":
    print(json.dumps(evaluate(), indent=2))
