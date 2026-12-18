import heapq
import math
from collections import Counter
from collections.abc import Iterator, KeysView

from pyredisearch.search.query import Expr, Not, Query, SearchError, positive, term, text


class Trie:
    __slots__ = ("children", "terminal")

    def __init__(self) -> None:
        self.children: dict[str, Trie] = {}
        self.terminal = False

    def insert(self, word: str) -> None:
        node = self
        for char in word:
            if char not in node.children:
                node.children[char] = Trie()
            node = node.children[char]
        node.terminal = True

    def remove(self, word: str) -> None:
        node = self
        path: list[tuple[Trie, str]] = []
        for char in word:
            path.append((node, char))
            node = node.children[char]
        node.terminal = False
        for parent, char in reversed(path):
            if node.children or node.terminal:
                break
            del parent.children[char]
            node = parent

    def words(self, prefix: str) -> Iterator[str]:
        if self.terminal:
            yield prefix
        for char in sorted(self.children):
            yield from self.children[char].words(prefix + char)

    def suggest(self, raw: bytes, count: int) -> list[bytes]:
        if len(raw) > 512 or not 1 <= count <= 100:
            raise SearchError("ERR invalid suggestion request")
        prefix = term(text(raw))
        node = self
        for char in prefix:
            if char not in node.children:
                return []
            node = node.children[char]
        result = []
        for word in node.words(prefix):
            result.append(word.encode())
            if len(result) == count:
                break
        return result


class Index:
    def __init__(self) -> None:
        self.trie = Trie()
        self.postings: dict[str, dict[bytes, int]] = {}
        self.docs: dict[bytes, Counter[str]] = {}
        self.lengths: dict[bytes, int] = {}
        self.total = 0

    def add(self, key: bytes, terms: Counter[str]) -> None:
        self.docs[key] = terms
        self.lengths[key] = size = terms.total()
        self.total += size
        for word, tf in terms.items():
            if word not in self.postings:
                self.postings[word] = {}
                self.trie.insert(word)
            self.postings[word][key] = tf

    def remove(self, key: bytes) -> None:
        self.total -= self.lengths.pop(key)
        for word in self.docs.pop(key):
            posting = self.postings[word]
            del posting[key]
            if not posting:
                del self.postings[word]
                self.trie.remove(word)

    def _ids(self, node: Expr) -> KeysView[bytes] | set[bytes]:
        # A read-only view avoids copying a common term before intersecting it.
        if isinstance(node, str):
            return self.postings.get(node, {}).keys()
        return self.matches(node)

    def matches(self, node: Expr) -> set[bytes]:
        if isinstance(node, str):
            return set(self.postings.get(node, {}))
        if isinstance(node, Not):
            return self.docs.keys() - self._ids(node.child)
        if node.op == "OR":
            result = self.matches(node.left)
            result.update(self._ids(node.right))
            return result
        left, right = node.left, node.right
        if isinstance(left, Not):
            left, right = right, left
        candidates = self._ids(left)
        if not candidates:
            return set()
        if isinstance(right, Not):
            excluded = self._ids(right.child)
            if len(candidates) < len(excluded):
                return {key for key in candidates if key not in excluded}
            return candidates - excluded
        return candidates & self._ids(right)

    def search(
        self, raw: bytes, offset: int = 0, count: int = 10
    ) -> tuple[int, list[tuple[bytes, float]]]:
        if not (offset >= 0 and 1 <= count <= 100 and offset + count <= 1000):
            raise SearchError("ERR invalid LIMIT")
        tree = Query(raw).root
        n = len(self.docs)
        if isinstance(tree, str):
            # A single posting list is already the exact result set. Walk it in
            # insertion order and avoid a second, randomly ordered hash table.
            matches = self.postings.get(tree)
            if not matches:
                return 0, []
            df = len(matches)
            factor = -math.log1p((n - df + 0.5) / (df + 0.5)) * 2.2
            scale = 0.9 * n / self.total
            lengths = self.lengths
            ranked = heapq.nsmallest(
                offset + count,
                (
                    (factor * tf / (tf + (0.3 + scale * lengths[key])), key)
                    for key, tf in matches.items()
                ),
            )
            return df, [(key, -score) for score, key in ranked[offset:]]
        candidates = self.matches(tree)
        if not candidates:
            return 0, []
        weights: list[tuple[dict[bytes, int], float]] = []
        for word in sorted(positive(tree)):
            posting = self.postings.get(word)
            if posting:
                df = len(posting)
                weights.append((posting, math.log1p((n - df + 0.5) / (df + 0.5)) * 2.2))
        if not weights:
            # Without a matching positive term every score is zero. Only IDs break ties.
            keys = heapq.nsmallest(offset + count, candidates)
            return len(candidates), [(key, 0.0) for key in keys[offset:]]
        scale = 0.9 * n / self.total
        lengths = self.lengths

        def scored() -> Iterator[tuple[float, bytes]]:
            for key in candidates:
                k = 0.3 + scale * lengths[key]
                score = 0.0
                for posting, weight in weights:
                    tf = posting.get(key, 0)
                    score += weight * tf / (tf + k)
                yield -score, key

        top = heapq.nsmallest(offset + count, scored())
        return len(candidates), [(key, -neg) for neg, key in top[offset:]]
