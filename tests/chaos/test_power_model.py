"""A conservative model discards everything after the last completed sync.

This is deliberately independent of the host page cache. It does not simulate a
particular device, filesystem reordering, firmware failures or a physical outage.
"""

import io
from pathlib import Path
from typing import BinaryIO

import pytest

from pyredisearch.persistence import disk as disk_module
from pyredisearch.persistence.disk import replay, sync
from pyredisearch.persistence.journal import Journal
from pyredisearch.storage.store import Store, Value


@pytest.mark.parametrize("policy", ["always", "everysec", "no"])
async def test_last_synchronized_prefix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, policy: str
) -> None:
    image = b""
    path = tmp_path / "power"

    def checkpoint(stream: BinaryIO) -> None:
        nonlocal image
        sync(stream)
        image = path.read_bytes()

    monkeypatch.setattr(disk_module, "sync", checkpoint)
    journal = Journal(path, policy)
    await journal.start(Store())
    try:
        # Inject a deterministic gap before the next scheduled synchronization.
        journal.last_sync = float("inf")
        journal.submit(((b"id", Value(b"accepted")),))
        assert await journal.barrier()
        recovered = Store()
        replay(io.BytesIO(image), recovered)
        assert recovered.get(b"id") == (Value(b"accepted") if policy == "always" else None)
    finally:
        await journal.close()
