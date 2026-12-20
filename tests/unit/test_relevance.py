import math

import pytest

from benchmarks.relevance import corpus, evaluate, metrics, plain
from benchmarks.vietnamese import AMBIGUOUS, DOCUMENTS, TOPICS


def test_metrics_reward_relevance_and_order_with_a_cutoff() -> None:
    labels = {"a": 3, "b": 1}
    assert metrics(["a", "b"], labels) == (1, 1)
    assert metrics([], labels) == (0, 0)
    discount = 1 / math.log2(3)
    assert metrics(["b", "a"], labels) == pytest.approx(((1 + 7 * discount) / (7 + discount), 1))
    results = ["b", *map(str, range(9)), "a"]
    assert metrics(results, labels) == pytest.approx((1 / (7 + discount), 0.5))
    with pytest.raises(ValueError):
        metrics(["a", "a"], labels)
    with pytest.raises(ValueError):
        metrics(["a"], {"a": 0})


def test_judgments_and_accent_tradeoff() -> None:
    for labels in [*TOPICS.values(), *AMBIGUOUS.values()]:
        assert labels and labels.keys() <= DOCUMENTS.keys()
        assert set(labels.values()) <= {1, 2, 3}
    report = evaluate()
    exact, folded = report["exact"], report["folded"]
    assert exact["plain"]["recall"] < folded["plain"]["recall"]
    assert folded["plain"] == folded["accented"]
    assert exact["ambiguous"]["ndcg"] > folded["ambiguous"]["ndcg"]


def test_noaccents_matches_an_independently_rebuilt_index() -> None:
    exact, reference = corpus(False), corpus(True)
    for q in [*TOPICS, *AMBIGUOUS, *(plain(q) for q in TOPICS)]:
        assert exact.index.search(q.encode(), noaccents=True) == reference.index.search(
            plain(q).encode()
        )


def test_folded_search_keeps_exact_postings_after_merging_disjoint_terms() -> None:
    idx = corpus(False).index
    before = {word: posting.copy() for word, posting in idx.postings.items()}
    assert idx.search(b"may", noaccents=True)[0] > idx.search("mây".encode())[0]
    assert idx.postings == before


def test_relaxed_ranking_keeps_exact_hits_first_and_deduplicates() -> None:
    from benchmarks.relevance import relaxed

    store = corpus(False)
    for query in [*TOPICS, *AMBIGUOUS, *(plain(q) for q in TOPICS)]:
        result = relaxed(store, query)
        exact = [key.decode() for key, _ in store.index.search(query.encode())[1]]
        assert result[: len(exact)] == exact
        assert len(result) == len(set(result)) <= 10
    assert relaxed(store, "má")[0] == "e02"
    assert relaxed(store, "ma")[0] == "e01"
    assert relaxed(store, "mã")[0] == "e03"
    assert "a05" in relaxed(store, "khôi phục dữ liệu")
    assert relaxed(store, "khôi phục dữ liệu")[:2] == ["a01", "a02"]


def test_partial_accent_quality_is_measured_on_the_same_queries() -> None:
    from benchmarks.relevance import partial_queries

    variants = partial_queries()
    assert len(variants) == 82
    assert variants["khoi phục du liệu"] == TOPICS["khôi phục dữ liệu"]
    assert variants.keys().isdisjoint(TOPICS)
    assert variants.keys().isdisjoint(map(plain, TOPICS))
    report = evaluate()
    for group in ("plain", "partial", "accented"):
        for metric in ("ndcg", "recall"):
            assert report["relaxed"][group][metric] > report["folded"][group][metric]
    assert report["relaxed"]["ambiguous"] == report["exact"]["ambiguous"]
