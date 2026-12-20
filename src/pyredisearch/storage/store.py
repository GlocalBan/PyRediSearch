"""The event loop owns all mutable state. Values shared with I/O are immutable."""

import heapq
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, replace

from pyredisearch.search.index import Index
from pyredisearch.search.query import analyze


class CommandError(ValueError):
    pass


def now_ms() -> int:
    return time.time_ns() // 1_000_000


@dataclass(frozen=True, slots=True)
class Value:
    data: bytes
    doc: bool = False
    until: int = 0


type Effects = tuple[tuple[bytes, Value | None], ...]


def _cost(key: bytes, value: Value, terms: Counter[str] | None) -> int:
    cost = 128 + len(key) + len(value.data)
    if terms:
        cost += sum(96 + 16 * len(word) for word in terms)
    return cost


class Node:
    __slots__ = ("cost", "key", "next", "prev", "value")

    def __init__(self, key: bytes, value: Value, cost: int) -> None:
        self.key = key
        self.value = value
        self.cost = cost
        self.prev = self.next = self

    def unlink(self) -> None:
        self.prev.next = self.next
        self.next.prev = self.prev

    def append_to(self, root: "Node") -> None:
        self.prev, self.next = root.prev, root
        root.prev.next = self
        root.prev = self


class ExpiredDocuments:
    """Retain at most one validated body for the duration of a cold replay."""

    def __init__(self) -> None:
        self._last: bytes | None = None

    def validate(self, body: bytes) -> None:
        if body != self._last:
            analyze(body)
            self._last = body


class Store:
    def __init__(self, budget: int = 256 << 20, clock: Callable[[], int] = now_ms) -> None:
        self.nodes: dict[bytes, Node] = {}
        self.index = Index()
        self.clock = clock
        self.budget = budget
        self.root = Node(b"", Value(b""), 0)
        self.timers: list[tuple[int, bytes]] = []
        self.timed = self.used = self.evicted = self.expired = 0
        self.changes: dict[bytes, Value | None] = {}
        self.invalidate: Callable[[bytes], None] = lambda key: None

    def __del__(self) -> None:
        # Retired or interrupted snapshots can leave a ring of large payloads
        # until cyclic GC runs. The node table keeps each node alive during unlink.
        for node in self.nodes.values():
            node.unlink()

    def _remove(self, node: Node, *, track: bool) -> None:
        key = node.key
        node.unlink()
        if node.value.doc:
            self.index.remove(key)
        del self.nodes[key]
        self.used -= node.cost
        if node.value.until:
            self.timed -= 1
            self._trim()
        self.invalidate(key)
        if track:
            self.changes[key] = None

    def _timer(self, node: Node) -> None:
        if node.value.until:
            self.timed += 1
            heapq.heappush(self.timers, (node.value.until, node.key))
            self._trim()

    def _trim(self) -> None:
        if not self.timed:
            self.timers.clear()
            return
        if len(self.timers) <= 2 * self.timed + 64:
            return
        # Avoid scanning permanent keys when only a few deadlines change.
        candidates: Iterable[Node] = self.nodes.values()
        if len(self.timers) * 16 <= len(self.nodes):
            keys = {key for _, key in self.timers}
            candidates = (self.nodes[key] for key in keys if key in self.nodes)
        self.timers = [(n.value.until, n.key) for n in candidates if n.value.until]
        heapq.heapify(self.timers)

    def expire_due(self, limit: int | None = None, *, now: int | None = None) -> None:
        now = self.clock() if now is None else now
        steps = 0
        while self.timers and self.timers[0][0] <= now and (limit is None or steps < limit):
            deadline, key = heapq.heappop(self.timers)
            steps += 1
            node = self.nodes.get(key)
            if node is not None and node.value.until == deadline:
                self._remove(node, track=False)
                self.expired += 1

    def get(self, key: bytes, *, touch: bool = False, now: int | None = None) -> Value | None:
        node = self.nodes.get(key)
        if node is None:
            return None
        value = node.value
        if value.until and value.until <= (self.clock() if now is None else now):
            self._remove(node, track=False)
            self.expired += 1
            return None
        if touch and node.next is not self.root:
            node.unlink()
            node.append_to(self.root)
        return value

    def delete(self, key: bytes, *, now: int | None = None) -> bool:
        if self.get(key, now=now) is None:
            return False
        self._remove(self.nodes[key], track=True)
        return True

    def expire(self, key: bytes, until: int | None, *, now: int | None = None) -> bool:
        """Set an absolute deadline, or remove the timer when given None."""
        now = self.clock() if now is None else now
        value = self.get(key, now=now)
        if value is None or (until is None and not value.until):
            return False
        if until is not None and until <= now:
            self._remove(self.nodes[key], track=True)
            return True
        node = self.nodes[key]
        self._retime(node, replace(value, until=until or 0))
        self.changes[key] = node.value
        return True

    def _retime(self, node: Node, value: Value) -> None:
        if node.value.until:
            self.timed -= 1
        node.value = value
        if value.until:
            self._timer(node)
        else:
            self._trim()
        self.invalidate(node.key)

    def put_strings(self, pairs: Iterable[tuple[bytes, bytes]], *, nx: bool) -> bool:
        # Keep the last value and the order of the last occurrence of each key.
        values: dict[bytes, Value] = {}
        for key, data in pairs:
            values.pop(key, None)
            values[key] = Value(data)
        now = self.clock()
        if nx and any(self.get(key, now=now) is not None for key in values):
            return False
        required = sum(_cost(key, value, None) for key, value in values.items())
        if required > self.budget:
            raise CommandError("OOM batch exceeds maxmemory")

        # All checks passed. Reclaim every target before selecting any LRU victims.
        for key in values:
            if (old := self.nodes.get(key)) is not None:
                self._remove(old, track=False)
        self._reserve(required, now=now)
        for key, value in values.items():
            self._put(key, value, None, replay=False)
        return True

    def _reserve(self, cost: int, *, now: int | None = None) -> None:
        if self.used + cost > self.budget:
            self.expire_due(now=now)
        while self.used + cost > self.budget:
            self._remove(self.root.next, track=True)
            self.evicted += 1

    def put(
        self, key: bytes, value: Value, *, replay: bool = False, now: int | None = None
    ) -> None:
        terms = analyze(value.data) if value.doc else None
        self._put(key, value, terms, replay=replay, now=now)

    def _put(
        self,
        key: bytes,
        value: Value,
        terms: Counter[str] | None,
        *,
        replay: bool,
        now: int | None = None,
    ) -> None:
        cost = _cost(key, value, terms)
        if cost > self.budget and not replay:
            raise CommandError("OOM value exceeds maxmemory")
        if (old := self.nodes.get(key)) is not None:
            self._remove(old, track=False)
        if not replay:
            if self.used + cost > self.budget:
                self._reserve(cost, now=now)
            self.changes[key] = value
        node = Node(key, value, cost)
        node.append_to(self.root)
        self.nodes[key] = node
        if terms:
            self.index.add(key, terms)
        self.used += cost
        self._timer(node)
        self.invalidate(key)

    def apply(
        self,
        effects: Effects,
        *,
        check_budget: bool = False,
        expired: ExpiredDocuments | None = None,
    ) -> None:
        # The common single permanent string in an AOF needs neither a clock
        # sample nor document analysis. Replica admission still checks net cost.
        if not check_budget and len(effects) == 1:
            key, value = effects[0]
            if value is not None and not value.doc and not value.until:
                self._put(key, value, None, replay=True)
                return
        now = self.clock()
        # Validate the entire frame before mutation. An identical live document has
        # already passed analysis and its index and memory charge are still valid.
        docs: dict[bytes, Counter[str]] = {}
        reusable: dict[bytes, Node] = {}
        for key, value in effects:
            if value is None or not value.doc:
                continue
            if value.until and value.until <= now:
                # Still validate expired documents before mutating any key,
                # but their term counts will never enter the index.
                if expired is None:
                    analyze(value.data)
                else:
                    expired.validate(value.data)
                continue
            old = self.nodes.get(key)
            if (
                old is not None
                and old.value.doc
                and (not old.value.until or old.value.until > now)
                and old.value.data == value.data
            ):
                reusable[key] = old
            else:
                docs[key] = analyze(value.data)
        if check_budget:
            if self.timers:
                self.expire_due(now=now)
            # A delta contains one final effect per key. A late deletion can fund an
            # earlier insertion, so check the net cost before mutating any live key.
            projected = self.used
            for key, value in effects:
                if key in reusable:
                    continue
                if (old := self.nodes.get(key)) is not None:
                    projected -= old.cost
                if value is not None and (not value.until or value.until > now):
                    projected += _cost(key, value, docs.get(key))
            if projected > self.budget:
                raise ValueError("insufficient replica memory")
        for key, value in effects:
            if value is None or (value.until and value.until <= now):
                if (old := self.nodes.get(key)) is not None:
                    self._remove(old, track=False)
            elif (node := reusable.get(key)) is not None:
                # Match the LRU order of a normal replayed replacement.
                node.unlink()
                node.append_to(self.root)
                self._retime(node, value)
            else:
                self._put(key, value, docs.get(key), replay=True)

    def take_changes(self) -> Effects:
        result = tuple(self.changes.items())
        self.changes.clear()
        return result

    def items(self) -> Iterator[tuple[bytes, Value]]:
        node = self.root.next
        while node is not self.root:
            yield node.key, node.value
            node = node.next
