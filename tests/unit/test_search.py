import heapq
import math
from collections.abc import Iterator
from typing import Any, Never
from unicodedata import normalize

import pytest
from hypothesis import given
from hypothesis import strategies as st

from pyredisearch.search import index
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
        assert s.index.docs == {key: tuple(dict.fromkeys(words)) for key, words in live.items()}
        words = {w for row in live.values() for w in row}
        assert words == s.index.postings.keys() == set(s.index.trie.words())
        assert s.index.total == sum(map(len, live.values()))
        for word in words:
            assert s.index.postings[word] == {
                key: v.count(word) for key, v in live.items() if word in v
            }


def test_folded_frequency_document_count_and_boolean_scoring() -> None:
    s = Store()
    s.put(b"a", doc("má Ma Mã"))
    s.put(b"b", doc("Mã điện"))
    s.put(b"c", doc("Điện hộp"))
    idx = s.index
    exact = idx.search(b"ma")
    assert exact[0] == 1
    total, hits = idx.search(b"ma", noaccents=True)
    assert total == 2 and [key for key, _ in hits] == [b"a", b"b"]
    idf = math.log1p(1.5 / 2.5)
    assert hits[0][1] == pytest.approx(idf * 2.2 * 3 / (3 + 0.3 + 0.9 * 9 / 7))
    assert hits[1][1] == pytest.approx(idf * 2.2 / (1 + 0.3 + 0.9 * 6 / 7))
    repeated = normalize("NFD", "(MÁ OR mã) ma").encode()
    assert idx.search(repeated, noaccents=True) == (total, hits)
    assert idx.search(b"ma NOT dien", noaccents=True) == (1, hits[:1])
    assert idx.search(b"NOT MA", noaccents=True) == (1, [(b"c", 0.0)])
    assert idx.search(b"NOT NOT ma", 1, 1, noaccents=True) == (2, hits[1:])
    assert idx.search(b"ma") == exact
    assert idx.search(b"mah", noaccents=True) == (0, [])


def test_folded_search_shares_the_live_trie() -> None:
    s = Store(760, clock=lambda: 10)
    s.put(b"a", doc("Đà"))
    s.put(b"b", doc("dạ"))
    assert s.index.search(b"da", noaccents=True)[0] == 2
    s.put(b"c", doc("đa"))
    assert s.evicted == 1
    s.put(b"b", Value(b"other"))
    assert s.index.search(b"da", noaccents=True)[1][0][0] == b"c"
    s.expire(b"c", 10)
    assert s.index.search(b"da", noaccents=True) == (0, [])
    assert not s.index.trie.children


def test_folded_query_limits_are_cumulative_and_leave_index_intact(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = Store()
    s.put(b"a", doc("ma má me mè"))
    idx = s.index
    monkeypatch.setattr(index, "MAX_MERGE", 3)
    assert idx.search(b"ma", noaccents=True)[0] == 1
    with pytest.raises(SearchError, match="too broad"):
        idx.search(b"ma NOT me", noaccents=True)
    monkeypatch.setattr(index, "MAX_VISITS", 2)
    with pytest.raises(SearchError, match="too broad"):
        idx.search(b"ma", noaccents=True)
    assert idx.search(b"ma me")[0] == 1
    with pytest.raises(SearchError):
        idx.search(b" " * 8192 + b"a", noaccents=True)


def test_folded_vietnamese_vowels_and_operator_boundaries() -> None:
    s = Store()
    s.put(b"a", doc("Á ằ Ấ ê ễ Ẹ Ỵ Ĩ Ơ ỡ ọ ố ứ ũ Đ NÓT"))
    s.put(b"b", doc("ñ ü Å"))
    assert s.index.search(b"a e y i o u d not", noaccents=True)[0] == 1
    assert s.index.search("NÓT".encode(), noaccents=True)[0] == 1
    assert s.index.search(b"n", noaccents=True) == (0, [])
    assert s.index.search("ñ".encode(), noaccents=True)[0] == 1
    assert s.index.search(b"NOT nonexistent", noaccents=True)[0] == 2
    assert s.index.matches("á") == {b"a"}


def test_suggest_matches_prefix_only_and_keeps_distinct_spellings() -> None:
    s = Store()
    s.put(b"x", doc("dạ Đá đà da đa Đà đào dancing"))
    s.put(b"y", doc("DẠ đá dê"))
    suggest = s.index.trie.suggest
    words = sorted("dạ đá đà da đa đào dancing".split())
    for prefix in ("da", "ĐA", normalize("NFD", "DẠ")):
        for count in (1, 3, 10, 100):
            expected = [word.encode() for word in words[:count]]
            assert suggest(prefix.encode(), count, noaccents=True) == expected
    assert suggest(b"da", 10) == [b"da", b"dancing"]
    assert suggest(b"daoo", 10, noaccents=True) == []
    s.put(b"x", Value(b"string"))
    assert suggest(b"da", 10, noaccents=True) == ["dạ".encode(), "đá".encode()]
    s.delete(b"y")
    assert suggest(b"da", 10, noaccents=True) == []


def test_folded_suggest_checks_entire_prefix_budget_before_emitting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = Store()
    s.put(b"x", doc("ma má me mè"))
    monkeypatch.setattr(index, "MAX_VISITS", 2)
    suggest = s.index.trie.suggest
    with pytest.raises(SearchError, match="too broad"):
        suggest(b"ma", 1, noaccents=True)
    assert suggest(b"ma", 1) == [b"ma"]
    assert suggest(b"m", 1, noaccents=True) == [b"ma"]
    for invalid in (b"ma ma", b"", b"\xff", b"a" * 65, b"x" * 513):
        with pytest.raises(SearchError):
            suggest(invalid, 1, noaccents=True)


def test_negations_cancel_without_enumerating_all_documents() -> None:
    s = Store()
    for key, body in [(b"a", "điện"), (b"b", "điển"), (b"c", "mây"), (b"d", "khác")]:
        s.put(key, doc(body))
    idx = s.index
    expected = idx.search(b"dien OR may", noaccents=True)
    expected_single = idx.search(b"dien", noaccents=True)

    class NoScan(dict[bytes, object]):
        def keys(self) -> Never:
            raise AssertionError("unexpected complete document scan")

        def __iter__(self) -> Iterator[bytes]:
            raise AssertionError("unexpected complete document scan")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(idx, "docs", NoScan(idx.docs))
        assert idx.search(b"NOT (NOT dien AND NOT may)", noaccents=True) == expected
        assert idx.search(b"NOT NOT dien", noaccents=True) == expected_single
        assert idx.search(b"NOT NOT missing", noaccents=True) == (0, [])


def test_exclusions_preserve_positive_scores_and_do_not_mutate_postings() -> None:
    s = Store()
    for key, body in [(b"z", "red red blue"), (b"a", "blue"), (b"y", "red"), (b"b", "green")]:
        s.put(key, doc(body))
    idx = s.index
    original = {term: posting.copy() for term, posting in idx.postings.items()}
    red = idx.search(b"red")[1]
    for query in (b"NOT blue OR red", b"red OR NOT blue", b"NOT (blue AND NOT red)"):
        assert idx.search(query) == (3, [*red, (b"b", 0.0)])
        assert idx.search(query, 2, 1) == (3, [(b"b", 0.0)])
        assert idx.search(query, 3, 1) == (3, [])
    assert idx.search(b"NOT red AND NOT blue") == (1, [(b"b", 0.0)])
    assert idx.search(b"NOT red OR NOT blue") == (3, [(b"a", 0.0), (b"b", 0.0), (b"y", 0.0)])
    assert idx.postings == original


@pytest.mark.parametrize("dense", [True, False])
def test_wide_search_avoids_per_document_lookups_for_every_query_term(
    dense: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    s = Store()
    tags = [f"tag{i}" for i in range(12)]
    query = " OR ".join(tags).encode()
    for i in range(100):
        body = " ".join(tags) if dense else tags[i % len(tags)]
        s.put(bytes([i]), doc(body + " extra" * (i % 3)))
    idx = s.index
    lookups = 0

    class CountingPosting(dict[bytes, int]):
        def get(self, key: bytes, default: Any = None) -> Any:
            nonlocal lookups
            lookups += 1
            return super().get(key, default)

    expected = idx.search(query, 11, 10)
    probes = {word: CountingPosting(posting) for word, posting in idx.postings.items()}
    monkeypatch.setattr(idx, "postings", probes)
    assert idx.search(query, 11, 10) == expected
    assert lookups < 100 * len(tags) // 2


def test_sparse_scores_respect_filters_and_fill_zero_score_slots() -> None:
    s = Store()
    for i in range(100):
        body = {0: "ma mây", 1: "má", 2: "má ma", 50: "ma mây", 99: "má"}.get(i, "x")
        s.put(bytes([i]), doc(body))
    idx = s.index
    query = b"(NOT x OR NOT may) AND NOT may OR ma NOT may"
    count, hits = idx.search(query, 0, 5, noaccents=True)
    exact = idx.search(b"ma NOT may", noaccents=True)[1]
    assert count == 98 and hits == [*exact, (bytes([3]), 0.0), (bytes([4]), 0.0)]
    assert idx.search(query, 1, 2, noaccents=True) == (98, exact[1:3])
    assert idx.search(query, 96, 10, noaccents=True) == (98, [(b"a", 0.0), (b"b", 0.0)])


@pytest.mark.parametrize(
    ("query", "budget", "fold"),
    [
        (b"common", 4, False),
        (b"NOT blue", 4, False),
        (b"red AND blue", 2 + 1 + 2, False),
        (b"red OR blue", 4 + 3 + 6, False),
        (b"red NOT blue", 4 + 1 + 1, False),
        (b"common OR all", 4 + 8, False),
        (b"NOT missing OR rare", 4 + 1, False),
        (b"ma", 3 + 2, True),
    ],
)
def test_search_work_boundaries(query: bytes, budget: int, fold: bool) -> None:
    s = Store()
    for i, words in enumerate(("red rare ma má", "red blue má", "blue", "green")):
        s.put(bytes([i]), doc(f"common all {words}"))
    idx = s.index
    expected = idx.search(query, noaccents=fold)
    with pytest.raises(SearchError, match="search work limit exceeded"):
        idx.search(query, noaccents=fold, work=index.SearchWork(budget - 1))
    assert idx.search(query, noaccents=fold, work=index.SearchWork(budget)) == expected
    assert idx.search(query, noaccents=fold) == expected


def test_search_work_charged_before_merged_ids_and_ranking(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Store()
    for i in range(10):
        s.put(bytes([i]), doc("ma má common"))
    idx = s.index

    class NoScan(dict[bytes, int]):
        def items(self) -> Never:
            raise AssertionError("ran ranking")

        def values(self) -> Never:
            raise AssertionError("scanned frequencies")

        def copy(self) -> Never:
            raise AssertionError("merged variants")

    probes = {term: NoScan(data) for term, data in idx.postings.items()}
    monkeypatch.setattr(idx, "postings", probes)
    for raw, fold in [(b"ma", True), (b"ma", False), (b"ma OR common", False)]:
        with pytest.raises(SearchError, match="work limit"):
            idx.search(raw, noaccents=fold, work=index.SearchWork(1))
    assert idx.search(b"ma", 10, work=index.SearchWork(1)) == (10, [])
    assert idx.search(b"ma AND missing", work=index.SearchWork(1)) == (0, [])
    with pytest.raises(SearchError, match="work limit"):
        idx.search(b"ma", 10, noaccents=True, work=index.SearchWork(19))


@pytest.mark.parametrize(
    ("query", "fold"),
    [
        (b"common", False),
        (b"missing", False),
        (b"NOT missing", False),
        (b"ma OR red", True),
        (b"ma AND NOT blue", True),
        (b"NOT (red OR blue)", False),
        (b"NOT (NOT red AND green)", False),
    ],
)
def test_count_only_matches_ranked_total_without_ranking(
    monkeypatch: pytest.MonkeyPatch, query: bytes, fold: bool
) -> None:
    s = Store()
    for i, words in enumerate(("red ma má", "blue má", "mã green", "green")):
        s.put(bytes([i]), doc(f"common {words}"))
    expected = s.index.search(query, noaccents=fold)[0]

    def reject(*args: object) -> Never:
        raise AssertionError("count should skip scoring and top-k")

    monkeypatch.setattr(heapq, "nsmallest", reject)
    monkeypatch.setattr(math, "log1p", reject)
    assert s.index.search(query, 0, 0, noaccents=fold) == (expected, [])


def test_count_only_work_charges_filter_and_accent_expansion() -> None:
    store = Store()
    for key, text in [(b"x", "ma red"), (b"y", "má red"), (b"z", "green")]:
        store.put(key, doc(text))
    work = index.SearchWork(4)
    assert store.index.search(b"ma AND red", 0, 0, noaccents=True, work=work) == (2, [])
    assert work.remaining == 0
    assert store.index.search(b"NOT green", 0, 0, work=work) == (2, [])
    with pytest.raises(SearchError, match="work limit"):
        store.index.search(b"ma", 0, 0, noaccents=True, work=work)
    with pytest.raises(SearchError, match="invalid LIMIT"):
        store.index.search(b"ma", 1, 0)


@pytest.mark.parametrize("partial", [False, True])
@pytest.mark.parametrize("repeated", [False, True])
def test_large_single_term_pages_match_full_bm25_after_folding_and_updates(
    partial: bool, repeated: bool
) -> None:
    s = Store()
    for i in reversed(range(400)):
        body = "má" if i % 2 else "ma"
        if partial and i % 4 == 0:
            body = "different"
        if repeated and i == 177:
            body += " ma"
        s.put(i.to_bytes(2), doc(body + " other" * (i % 5)))
    s.delete((3).to_bytes(2))
    s.put((9).to_bytes(2), Value(b"changed"))
    idx = s.index
    frequencies = {}
    for key, value in s.items():
        words = value.data.decode().split()
        if tf := words.count("ma") + words.count("má"):
            frequencies[key] = tf
    n, df = len(idx.docs), len(frequencies)
    weight = math.log1p((n - df + 0.5) / (df + 0.5)) * 2.2
    scale = 0.9 * n / idx.total
    expected = sorted(
        (-weight * tf / (tf + (0.3 + scale * idx.lengths[key])), key)
        for key, tf in frequencies.items()
    )
    for start in (0, 10, 128, df - 5, df):
        total, hits = idx.search(b"ma", start, 10, noaccents=True)
        assert total == df
        assert hits == [(key, -score) for score, key in expected[start : start + 10]]


def test_compact_prefixes_split_and_merge_on_term_removal() -> None:
    s = Store()
    trie = s.index.trie
    s.put(b"long", doc("điệnthoại"))
    s.put(b"branch", doc("điệntrở"))
    s.put(b"prefix", doc("điện"))
    assert trie.suggest("điệ".encode(), 3) == [
        word.encode() for word in ("điện", "điệnthoại", "điệntrở")
    ]
    assert s.index.search(b"dien", noaccents=True)[0] == 1
    s.delete(b"prefix")
    assert s.index.search(b"dien", noaccents=True) == (0, [])
    assert trie.suggest(b"dient", 3, noaccents=True) == [
        word.encode() for word in ("điệnthoại", "điệntrở")
    ]
    s.delete(b"branch")
    assert trie.children and trie.children["đ"].children is None
    assert trie.suggest(b"dienth", 1, noaccents=True) == ["điệnthoại".encode()]
    assert trie.suggest(b"dientr", 1, noaccents=True) == []
    s.delete(b"long")
    assert not trie.children


def test_compressed_path_still_charges_each_matched_character() -> None:
    trie = index.Trie()
    trie.insert("điệnthoại")
    assert trie.variants("dienx", 4) == ([], 0)
    with pytest.raises(SearchError, match="too broad"):
        trie.variants("dient", 4)


def test_common_terms_keep_id_and_length_together_after_reinsertion() -> None:
    store = Store()
    for i in range(256):
        store.put(bytes([i]), doc("mây trời" + " xanh" * (i % 7)))
    for i in reversed(range(0, 256, 3)):
        key = bytes([i])
        assert store.delete(key)
        store.put(key, doc("mây trời" + " sáng" * (i % 5)))
    idx = store.index
    expected = sorted((len(value.data.split()), key) for key, value in store.items() if value.doc)
    for query in ("mây", "mây AND trời"):
        for offset, count in ((0, 1), (12, 10), (170, 100)):
            total, hits = idx.search(query.encode(), offset, count)
            assert total == 256
            assert [key for key, _ in hits] == [key for _, key in expected[offset : offset + count]]


def test_universal_terms_share_length_order_only_until_document_changes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 1
    store = Store(clock=lambda: now)
    idx = store.index
    for i in reversed(range(150)):
        store.put(i.to_bytes(2), doc("điện mây khác"))
    first = idx.search(b"dien", 0, 10, noaccents=True)[1]
    assert [k for k, _ in first] == [i.to_bytes(2) for i in range(10)]

    def rescan(*args: object, **kwargs: object) -> Never:
        raise AssertionError("rescanned unchanged document lengths")

    with monkeypatch.context() as patch:
        patch.setattr(heapq, "nsmallest", rescan)
        store.put(b"string", Value(b"ignored"))
        assert idx.search("mây".encode(), 2, 5)[1] == first[2:7]
        pair = idx.search(b"dien AND may", 0, 10, noaccents=True)
        assert pair == (150, [(key, score * 2) for key, score in first])
        with pytest.raises(index.SearchLimit):
            idx.search("mây".encode(), work=index.SearchWork(149))

    def top() -> bytes:
        return idx.search("mây".encode(), 0, 1)[1][0][0]

    assert idx.search("mây".encode(), 140, 10)[1][-1][0] == (149).to_bytes(2)
    store.put(b"temp", doc("mây", until=2))
    assert top() == b"temp"
    now = 2
    store.expire_due()
    assert top() == b"\0\0"
    store.put(b"\0\0", doc("mây thêm nhiều từ"))
    assert top() == b"\0\1"
    store.delete(b"\0\1")
    assert top() == b"\0\2"


def test_folded_universal_proof_expires_with_documents(monkeypatch: pytest.MonkeyPatch) -> None:
    store = Store()
    idx = store.index
    for i in range(160):
        store.put(bytes([i]), doc(("máy" if i % 2 else "mây") + " trời" + " hoa" * (i % 3)))
    first = idx.search(b"may", noaccents=True)
    rare = idx.search(b"may AND hoa", noaccents=True)
    assert first == idx.search("trời".encode())

    class Guard(dict[bytes, int]):
        def copy(self) -> dict[bytes, int]:
            raise AssertionError("repeated merge of unchanged universal spellings")

    with monkeypatch.context() as patch:
        for word in ("máy", "mây"):
            patch.setitem(idx.postings, word, Guard(idx.postings[word]))
        assert idx.search(b"may", noaccents=True) == first
        assert idx.search(b"may AND hoa", noaccents=True) == rare
        assert idx.search(b"NOT may", noaccents=True) == (0, [])
        with pytest.raises(index.SearchLimit):
            idx.search(b"may", noaccents=True, work=index.SearchWork(319))
        patch.setattr(index, "MAX_MERGE", 159)
        with pytest.raises(SearchError, match="too broad"):
            idx.search(b"may", noaccents=True)

    # One missing ID and one shared by both spellings still sum to 160 postings.
    store.put(b"\0", doc("hoa"))
    store.put(b"\1", doc("máy mây"))
    assert idx.search(b"may", noaccents=True)[0] == 159
    assert idx.search(b"NOT may", noaccents=True) == (1, [(b"\0", 0.0)])
    store.put(b"\0", doc("mây"))
    store.put(b"\1", doc("máy máy"))
    for _ in range(2):
        assert idx.search(b"may", noaccents=True)[1][0][0] == b"\1"


def test_repeated_terms_share_text_and_keep_individual_frequencies() -> None:
    store = Store()
    for i in range(100):
        store.put(bytes([i]), doc("điện " * (i + 1) + f"mã{i}"))
    idx = store.index
    spellings = [word for words in idx.docs.values() for word in words if word == "điện"]
    assert len(spellings) == 100
    assert len({id(word) for word in spellings}) == 1
    assert idx.postings["điện"] == {bytes([i]): i + 1 for i in range(100)}
    for i in range(100):
        store.delete(bytes([i]))
    assert not idx.docs and not idx.postings and not idx.trie.children
