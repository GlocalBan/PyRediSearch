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
