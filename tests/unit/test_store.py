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
