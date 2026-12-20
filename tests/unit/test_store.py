import gc
import weakref
from collections import OrderedDict

import pytest
from hypothesis import given
from hypothesis import strategies as st

from pyredisearch.storage.store import CommandError, Store, Value


@given(st.lists(st.tuples(st.sampled_from(["get", "put", "del"]), st.integers(0, 7)), max_size=140))
def test_model(ops: list[tuple[str, int]]) -> None:
    store = Store(130 * 4)
    model: OrderedDict[bytes, bytes] = OrderedDict()
    for op, num in ops:
        k = bytes([num])
        if op == "put":
            store.put(k, Value(k))
            model[k] = k
            model.move_to_end(k)
            if len(model) > 4:
                model.popitem(last=False)
        elif op == "del":
            assert store.delete(k) == (model.pop(k, None) is not None)
        else:
            assert store.get(k, touch=True) == (Value(k) if k in model else None)
            if k in model:
                model.move_to_end(k)
        assert [key for key, _ in store.items()] == list(model)
        assert store.used == 130 * len(model) <= store.budget
        assert set(store.nodes) == set(model)


def test_timers_and_replace() -> None:
    t = 100
    s = Store(200, lambda: t)
    s.put(b"x", Value(b"1", until=101))
    for i in range(200):
        s.expire(b"x", 200 + i)
    assert len(s.timers) <= 66
    t = 201
    s.expire_due(128)
    assert s.get(b"x") is not None
    with pytest.raises(CommandError):
        s.put(b"x", Value(b"x" * 100))
    assert s.get(b"x") is not None
    t = 400
    assert s.get(b"x") is None
    assert s.used == 0
    s.put(b"z", Value(b"3", until=405))
    t = 405
    s.expire_due(128)
    assert not s.nodes
    assert s.expired == 2


@pytest.mark.parametrize("permanent", [0, 2000])
def test_timer_rebuild_keeps_one_current_deadline_per_live_key(permanent: int) -> None:
    now = 1
    s = Store(clock=lambda: now)
    for i in range(permanent):
        s.put(str(i).encode(), Value(b"v"), replay=True)
    s.apply(
        (
            (b"doc", Value(b"cloud", True, 20)),
            (b"gone", Value(b"x", until=30)),
            (b"keep", Value(b"x", until=40)),
            (b"last", Value(b"x", until=200)),
        )
    )
    s.apply(((b"gone", None), (b"keep", Value(b"permanent"))))
    # Cross the compaction threshold with duplicate entries and stale deadlines.
    for _ in range(65):
        assert s.expire(b"doc", 100)
    assert s.timers == [(100, b"doc"), (200, b"last")]
    now = 100
    s.expire_due()
    assert not s.index.docs and not s.index.postings
    assert s.expired == 1 and s.get(b"keep") == Value(b"permanent")
    s.apply(((b"last", None),))
    assert not s.timers and s.timed == 0
    assert len(s.nodes) == permanent + 1


def test_replayed_deletions_bound_stale_timers_without_a_timer_tick() -> None:
    store = Store(clock=lambda: 0)
    keys = [str(i).encode() for i in range(512)]
    store.apply(tuple((key, Value(b"v", until=500)) for key in keys))
    store.apply(tuple((key, None) for key in keys[1:]))
    assert store.timed == 1 and len(store.timers) <= 66
    assert store.get(keys[0]) == Value(b"v", until=500)


def test_discarded_store_releases_payloads_without_cyclic_collection() -> None:
    class Tracked(Value):
        pass

    enabled = gc.isenabled()
    gc.disable()
    try:
        store = Store()
        for i in range(4):
            store.put(bytes([i]), Tracked(b"v"), replay=True)
        values = [weakref.ref(node.value) for node in store.nodes.values()]
        assert all(ref() is not None for ref in values)
        del store
        assert all(ref() is None for ref in values)
    finally:
        if enabled:
            gc.enable()
