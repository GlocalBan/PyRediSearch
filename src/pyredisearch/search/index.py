import heapq
import math
from collections import Counter
from collections.abc import Iterable, Iterator, KeysView, Mapping

from pyredisearch.search.query import (
    FOLD,
    VARIANTS,
    Expr,
    Not,
    Query,
    SearchError,
    positive,
    term,
    text,
)

type Posting = dict[bytes, int] | _OncePerDocument
type Postings = Mapping[str, Posting]
type IDs = KeysView[bytes] | set[bytes]
MAX_VISITS = 4096
MAX_MERGE = 262_144
MAX_SCORES = 65_536
TOO_BROAD = "ERR accent expansion too broad"


class SearchLimit(SearchError):
    pass


class SearchWork:
    """Charge whole phases before walking IDs. One budget can span an EXEC."""

    __slots__ = ("remaining",)

    def __init__(self, maximum: int) -> None:
        if maximum < 0:
            raise ValueError("negative search work limit")
        self.remaining: int | None = maximum or None

    def charge(self, units: int) -> None:
        if self.remaining is not None:
            if units > self.remaining:
                raise SearchLimit("ERR search work limit exceeded")
            self.remaining -= units


class Trie:
    """Radix tree. Only branch points and complete words need nodes."""

    __slots__ = ("children", "prefix", "terminal")

    def __init__(self, prefix: str = "", *, terminal: bool = False) -> None:
        self.children: dict[str, Trie] | None = None
        self.prefix = prefix
        self.terminal = terminal

    def insert(self, word: str) -> None:
        node = self
        while len(node.prefix) < len(word):
            start = len(node.prefix)
            char = word[start]
            children = node.children
            if children is None:
                children = node.children = {}
            child = children.get(char)
            if child is None:
                children[char] = Trie(word, terminal=True)
                return
            if word.startswith(child.prefix):
                node = child
                continue
            # Split at the first differing character or the end of a new prefix.
            end = start + 1
            while end < len(word) and word[end] == child.prefix[end]:
                end += 1
            branch = Trie(word[:end])
            branch.children = {child.prefix[end]: child}
            children[char] = branch
            node = branch
        node.terminal = True

    def remove(self, word: str) -> None:
        node = self
        path: list[tuple[Trie, str]] = []
        while len(node.prefix) < len(word):
            char = word[len(node.prefix)]
            path.append((node, char))
            assert node.children
            node = node.children[char]
        assert node.prefix == word and node.terminal
        node.terminal = False
        for parent, char in reversed(path):
            assert parent.children
            if node.terminal or (node.children and len(node.children) > 1):
                break
            if node.children:
                parent.children[char] = next(iter(node.children.values()))
                break
            del parent.children[char]
            if not parent.children:
                parent.children = None
            node = parent

    def words(self) -> Iterator[str]:
        if self.terminal:
            yield self.prefix
        if not self.children:
            return
        for char in sorted(self.children):
            yield from self.children[char].words()

    def variants(self, word: str, visits: int) -> tuple[list["Trie"], int]:
        # Charge each matched character, including partial compressed edges.
        level = [self]
        for pos, char in enumerate(word):
            children = []
            choices = VARIANTS.get(char, char)
            for node in level:
                if pos < len(node.prefix):
                    if node.prefix[pos] in choices:
                        children.append(node)
                        visits -= 1
                elif node.children:
                    for candidate in choices:
                        child = node.children.get(candidate)
                        if child is not None:
                            children.append(child)
                            visits -= 1
                if visits < 0:
                    raise SearchError(TOO_BROAD)
            level = children
            if not level:
                break
        return level, visits

    def suggest(self, raw: bytes, count: int, *, noaccents: bool = False) -> list[bytes]:
        if len(raw) > 512 or not 1 <= count <= 100:
            raise SearchError("ERR invalid suggestion request")
        prefix = term(text(raw))
        if noaccents:
            roots, _ = self.variants(prefix.translate(FOLD), MAX_VISITS)
            roots.sort(key=lambda node: node.prefix)
        else:
            node = self
            while len(node.prefix) < len(prefix):
                if not node.children:
                    return []
                child = node.children.get(prefix[len(node.prefix)])
                if child is None:
                    return []
                node = child
            if not node.prefix.startswith(prefix):
                return []
            roots = [node]
        result = []
        for node in roots:
            for word in node.words():
                result.append(word.encode())
                if len(result) == count:
                    return result
        return result


class _OncePerDocument(Mapping[bytes, int]):
    """A posting with constant frequency, backed by the existing document IDs."""

    def __init__(self, lengths: dict[bytes, int]) -> None:
        self.lengths = lengths

    def __len__(self) -> int:
        return len(self.lengths)

    def __iter__(self) -> Iterator[bytes]:
        return iter(self.lengths)

    def __getitem__(self, key: bytes) -> int:
        if key not in self.lengths:
            raise KeyError(key)
        return 1


class _TermPosting(dict[bytes, int]):
    """Own one spelling for all documents until the last occurrence is removed."""

    __slots__ = ("word",)

    def __init__(self, word: str) -> None:
        self.word = word


class Index:
    def __init__(self) -> None:
        self.trie = Trie()
        self.postings: dict[str, _TermPosting] = {}
        self._folded_once: set[str] = set()
        self.docs: dict[bytes, tuple[str, ...]] = {}
        self.lengths: dict[bytes, int] = {}
        self.total = 0
        self._shortest: list[tuple[int, bytes]] = []

    def _by_length(self, limit: int) -> list[tuple[int, bytes]]:
        # Universal single-occurrence terms share this order. Retain only the
        # largest requested prefix (at most 1000 pairs), never query scores.
        if len(self._shortest) < min(limit, len(self.lengths)):
            sizes = zip(self.lengths.values(), self.lengths, strict=True)
            self._shortest = heapq.nsmallest(limit, sizes)
        return self._shortest[:limit]

    def add(self, key: bytes, terms: Counter[str]) -> None:
        self._shortest.clear()
        self._folded_once.clear()
        # Removal needs distinct terms only. Frequencies live in the postings.
        words = []
        self.lengths[key] = size = terms.total()
        self.total += size
        for word, tf in terms.items():
            posting = self.postings.get(word)
            if posting is None:
                posting = self.postings[word] = _TermPosting(word)
                self.trie.insert(word)
            posting[key] = tf
            words.append(posting.word)
        self.docs[key] = tuple(words)

    def remove(self, key: bytes) -> None:
        self._shortest.clear()
        self._folded_once.clear()
        self.total -= self.lengths.pop(key)
        for word in self.docs.pop(key):
            posting = self.postings[word]
            del posting[key]
            if not posting:
                del self.postings[word]
                self.trie.remove(word)

    def _folded(self, words: set[str], work: SearchWork) -> Postings:
        # Only traverse existing spellings. No extra index to maintain on expiry or replay.
        result: dict[str, Posting] = {}
        visits, remaining = MAX_VISITS, MAX_MERGE
        for word in sorted(words):
            level, visits = self.trie.variants(word, visits)
            variants = [
                self.postings[node.prefix]
                for node in level
                if node.terminal and len(node.prefix) == len(word)
            ]
            if len(variants) == 1:
                result[word] = variants[0]
            elif variants:
                size = sum(map(len, variants))
                remaining -= size
                if remaining < 0:
                    raise SearchError(TOO_BROAD)
                work.charge(size)
                if word in self._folded_once:
                    result[word] = _OncePerDocument(self.lengths)
                    continue
                # Bulk-copy disjoint spellings. Only shared IDs require summing tf.
                variants.sort(key=len)
                merged = variants.pop().copy()
                for posting in variants:
                    if merged.keys().isdisjoint(posting):
                        merged.update(posting)
                    else:
                        for key, tf in posting.items():
                            merged[key] = merged.get(key, 0) + tf
                # Remember only the word, never a second copy of every posting.
                if (
                    len(self._folded_once) < 64
                    and len(merged) == size == len(self.docs) >= 128
                    and sum(merged.values()) == size
                ):
                    self._folded_once.add(word)
                result[word] = merged
        return result

    def _select(self, node: Expr, postings: Postings, work: SearchWork) -> tuple[IDs, bool]:
        """Return IDs and whether they are exclusions. Only the root needs a complement."""
        if isinstance(node, str):
            ids: IDs = postings.get(node, {}).keys()
            if len(ids) == len(self.docs):
                return set(), True
            return ids, False
        if isinstance(node, Not):
            ids, excluded = self._select(node.child, postings, work)
            if not excluded and len(ids) == len(self.docs):
                return set(), False
            return ids, not excluded

        union = node.op == "OR"
        left, invert_left = self._select(node.left, postings, work)
        if not left:
            # Short-circuit the absorbing operand and skip the identity operand.
            if invert_left == union:
                return left, invert_left
            return self._select(node.right, postings, work)
        right, invert_right = self._select(node.right, postings, work)
        if not right:
            return (right, invert_right) if invert_right == union else (left, invert_left)
        if invert_left == invert_right:
            # De Morgan swaps intersection and union for two exclusions.
            if union == invert_left:
                work.charge(min(len(left), len(right)))
                return left & right, invert_left
            work.charge(len(left) + len(right))
            if isinstance(left, set):
                left.update(right)
                return left, invert_left
            return left | right, invert_left

        # A AND NOT B includes A - B. NOT A OR B excludes A - B.
        if invert_left != union:
            left, right = right, left
        work.charge(len(left) + len(right))
        if len(left) < len(right):
            return {key for key in left if key not in right}, union
        return left - right, union

    def matches(self, node: Expr, postings: Postings | None = None) -> set[bytes]:
        ids, excluded = self._select(
            node, self.postings if postings is None else postings, SearchWork(0)
        )
        return self.docs.keys() - ids if excluded else set(ids)

    def search(
        self,
        raw: bytes,
        offset: int = 0,
        count: int = 10,
        *,
        noaccents: bool = False,
        work: SearchWork | None = None,
    ) -> tuple[int, list[tuple[bytes, float]]]:
        if (offset, count) != (0, 0) and not (
            offset >= 0 and 1 <= count <= 100 and offset + count <= 1000
        ):
            raise SearchError("ERR invalid LIMIT")
        query = Query(raw, noaccents=noaccents)
        work = work or SearchWork(0)
        tree = query.root
        postings = self.postings if query.folded is None else self._folded(query.folded, work)
        n = len(self.docs)
        if isinstance(tree, str):
            # A single posting list is already the exact result set. Walk it in
            # insertion order and avoid a second, randomly ordered hash table.
            matches = postings.get(tree)
            if not matches:
                return 0, []
            df = len(matches)
            if not count or df <= offset:
                return df, []
            work.charge(df)
            factor = -math.log1p((n - df + 0.5) / (df + 0.5)) * 2.2
            scale = 0.9 * n / self.total
            lengths = self.lengths
            # All frequencies are positive. A sum equal to df proves that
            # shorter documents rank first, with the same binary tie-break.
            if isinstance(matches, _OncePerDocument) or (
                df >= 128 and next(reversed(matches.values())) == 1 and sum(matches.values()) == df
            ):
                if df == n:
                    page = self._by_length(offset + count)
                else:
                    page = heapq.nsmallest(offset + count, ((lengths[key], key) for key in matches))
                return df, [
                    (key, -factor / (1 + (0.3 + scale * size))) for size, key in page[offset:]
                ]
            ranked = heapq.nsmallest(
                offset + count,
                (
                    (factor * tf / (tf + (0.3 + scale * lengths[key])), key)
                    for key, tf in matches.items()
                ),
            )
            return df, [(key, -score) for score, key in ranked[offset:]]
        ids, excluded = self._select(tree, postings, work)
        total = n - len(ids) if excluded else len(ids)
        if not count or total <= offset:
            return total, []
        candidates: Iterable[bytes] = ids
        if excluded:
            candidates = (key for key in self.docs if key not in ids) if ids else self.docs.keys()
        weights: list[tuple[Posting, float]] = []
        for word in sorted(positive(tree)):
            posting = postings.get(word)
            if posting:
                df = len(posting)
                weights.append((posting, math.log1p((n - df + 0.5) / (df + 0.5)) * 2.2))
        # A complement can walk the whole corpus even when very few IDs survive.
        work.charge(n if excluded else total)
        if not weights:
            # Without a matching positive term every score is zero. Only IDs break ties.
            keys = heapq.nsmallest(offset + count, candidates)
            return total, [(key, 0.0) for key in keys[offset:]]
        scale = 0.9 * n / self.total
        lengths = self.lengths

        # If every positive term occurs once everywhere, BM25 decreases strictly
        # with document length. Score only the selected page, in the original order.
        limit = offset + count
        entries = sum(len(posting) for posting, _ in weights)
        pairs = total * len(weights)
        sparse = min(total, entries) <= MAX_SCORES and entries * 3 <= pairs
        work.charge(entries if sparse else pairs)
        if (
            total == n
            and entries == pairs
            and all(isinstance(p, _OncePerDocument) or sum(p.values()) == n for p, _ in weights)
        ):
            page = self._by_length(limit)
            hits = []
            for size, key in page[offset:]:
                k = 0.3 + scale * size
                score = 0.0
                for _, weight in weights:
                    score += weight / (1 + k)
                hits.append((key, score))
            return total, hits

        def scored() -> Iterator[tuple[float, bytes]]:
            if sparse:
                # Sparse disjunctions: accumulate actual postings in stable term order.
                scores: dict[bytes, float] = {}
                for posting, weight in weights:
                    for key, tf in posting.items():
                        if (key in ids) == excluded:
                            continue
                        k = 0.3 + scale * lengths[key]
                        scores[key] = scores.get(key, 0.0) + weight * tf / (tf + k)
                if len(scores) >= limit or len(scores) == total:
                    for key, score in scores.items():
                        yield -score, key
                else:
                    for key in candidates:
                        yield -scores.get(key, 0.0), key
                return
            for key in candidates:
                k = 0.3 + scale * lengths[key]
                score = 0.0
                for posting, weight in weights:
                    if tf := posting.get(key, 0):
                        score += weight * tf / (tf + k)
                yield -score, key

        top = heapq.nsmallest(offset + count, scored())
        return total, [(key, -neg) for neg, key in top[offset:]]
