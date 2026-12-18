import math
from unicodedata import normalize

import pytest
from hypothesis import given
from hypothesis import strategies as st

from pyredisearch.search.query import SearchError
from pyredisearch.storage.store import Store, Value


def doc(text: str, until: int = 0) -> Value:
    return Value(text.encode(), True, until)


def test_hand_calculation_and_normalization() -> None:
    s = Store()
    s.put(b"d1", doc("Mây mây"))
    s.put(b"d2", doc("biển"))
    n, hits = s.index.search(normalize("NFD", "MÂY").encode())
    assert n == 1 and hits[0][0] == b"d1"
    assert hits[0][1] == pytest.approx(math.log(2) * 4.4 / 3.5)
    assert s.index.search(b"may") == (0, [])
    assert s.index.trie.suggest(b"m", 10) == ["mây".encode()]


def test_boolean_operators_with_rare_common_and_negated_terms() -> None:
    s = Store()
    for key, body in ((b"a", "mây"), (b"b", "mây mưa"), (b"c", "mây gió"), (b"d", "gió")):
        s.put(key, doc(body))
    operands = {
        "mưa": {b"b"},
        "mây": {b"a", b"b", b"c"},
        "nắng": set(),
        "NOT mưa": {b"a", b"c", b"d"},
        "(mưa OR gió)": {b"b", b"c", b"d"},
        "NOT (mưa OR gió)": {b"a"},
    }
    for left, a in operands.items():
        for right, b in operands.items():
            for op, expected in (("AND", a & b), ("OR", a | b)):
                total, hits = s.index.search(f"{left} {op} {right}".encode())
                assert total == len(expected)
                assert {key for key, _ in hits} == expected
                assert s.index.search(f"{right} {op} {left}".encode()) == (total, hits)


def test_zero_scores_paginate_by_binary_id() -> None:
    s = Store()
    for key in (b"\xff", b"a", b"\x00", b"b"):
        s.put(key, doc("cloud"))
    assert s.index.search(b"NOT rain OR missing", 1, 2) == (4, [(b"a", 0.0), (b"b", 0.0)])
    assert s.index.search(b"NOT rain AND NOT snow", 3, 2) == (4, [(b"\xff", 0.0)])


def test_boolean_and_deterministic_ties() -> None:
    s = Store()
    for k, data in [(b"b", "blue sky"), (b"a", "blue sky"), (b"c", "sea sky"), (b"d", "sand")]:
        s.put(k, doc(data))
    idx = s.index
    assert idx.search(b"blue sky")[1][0][0] == b"a"
    assert idx.search(b"blue AND sky", 1, 1)[1][0][0] == b"b"
    assert idx.search(b"blue OR sea AND sand")[0] == 2
    assert idx.search(b"(blue OR sea) AND NOT sea")[0] == 2
    assert idx.search(b"NOT sky") == (1, [(b"d", 0.0)])
    assert idx.search(b"NOT NOT blue") == idx.search(b"blue blue")


@pytest.mark.parametrize(
    "query",
    [b"", b"()", b"OR", b"NOT", b"x AND", b"x AND OR b", b"(x", b"x)", b"x!", b"\xff", b"x " * 65],
)
def test_invalid_query(query: bytes) -> None:
    with pytest.raises(SearchError):
        Store().index.search(query)


def test_prune_ghosts_even_when_prefix_is_shared() -> None:
    now = 5
    s = Store(770, lambda: now)
    s.put(b"1", doc("red", 6))
    s.put(b"2", doc("redder"))
    now = 6
    s.expire_due()
    assert s.index.trie.suggest(b"red", 10) == [b"redder"]
    s.put(b"3", doc("pale"))
    s.put(b"4", doc("rose"))
    assert s.get(b"2") is None
    assert s.index.search(b"redder") == (0, [])
    s.put(b"3", Value(b"regular"))
    assert s.index.search(b"pale") == (0, [])
    s.delete(b"4")
    assert not s.index.trie.children and s.index.total == 0
    assert not s.index.postings and not s.index.docs


@given(
    st.lists(
        st.tuples(
            st.integers(1, 6),
            st.sampled_from(["alpha", "alpha beta", "beta", "str", "del", "expire"]),
        ),
        min_size=1,
        max_size=70,
    )
)
def test_index_invariants(ops: list[tuple[int, str]]) -> None:
    s = Store(1400)
    for num, op in ops:
        k = bytes([num])
        if op == "del":
            s.delete(k)
        elif op == "expire":
            s.expire(k, 0)
        else:
            s.put(k, doc(op) if op != "str" else Value(b"x"))
        live = {key: v.data.decode().split() for key, v in s.items() if v.doc}
        assert s.index.docs.keys() == live.keys()
        words = {w for row in live.values() for w in row}
        assert words == s.index.postings.keys() == set(s.index.trie.words(""))
        assert s.index.total == sum(map(len, live.values()))
        for word in words:
            assert s.index.postings[word] == {
                key: v.count(word) for key, v in live.items() if word in v
            }
