"""A conservative model discards everything after the last completed sync.

This is deliberately independent of the host page cache. It does not simulate a
particular device, filesystem reordering, firmware failures or a physical outage.
"""

import io
import os
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import BinaryIO

import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from pyredisearch.persistence import disk as disk_module
from pyredisearch.persistence.disk import replay, sync, sync_directory
from pyredisearch.persistence.journal import Journal
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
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


@pytest.mark.chaos
@pytest.mark.parametrize("fault", ["replace", "directory", "none"])
async def test_ack_after_rewrite_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    """A file sync saves bytes. Only a directory sync publishes the new inode."""
    path = tmp_path / "log"
    journal = Journal(path, "always")
    images: dict[int, bytes] = {}
    published = 0

    def save_data(stream: BinaryIO) -> None:
        sync(stream)
        inode = os.fstat(stream.fileno()).st_ino
        source = path if path.stat().st_ino == inode else journal.disk.tmp
        images[inode] = source.read_bytes()

    def save_name(file: Path) -> None:
        nonlocal published
        sync_directory(file)
        published = file.stat().st_ino

    def interrupt(*args: Path) -> None:
        raise OSError("injected rewrite failure")

    monkeypatch.setattr(disk_module, "sync", save_data)
    monkeypatch.setattr(disk_module, "sync_directory", save_name)
    server = Server(Database(journal=journal))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=3) as client:
            assert await client.set("before", "one")
            original = published
            with monkeypatch.context() as patch:
                if fault == "replace":
                    patch.setattr(os, "replace", interrupt)
                elif fault == "directory":
                    patch.setattr(disk_module, "sync_directory", interrupt)
                command: Callable[[str], Awaitable[object]] = client.execute_command
                await command("BGREWRITEAOF")
                assert journal.rewrite
                await journal.rewrite
            assert journal.failed == (fault != "none")
            assert (path.stat().st_ino == original) == (fault == "replace")
            if journal.failed:
                with pytest.raises(ResponseError, match="MISCONF"):
                    await client.set("rejected", "x")
    finally:
        await server.close()

    # Restart while the new name may still be visible only in the OS cache.
    server = Server(Database(journal=Journal(path, "always")))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=3) as client:
            assert await client.get("before") == b"one"
            assert await client.set("after", "two")
            # A second failure loses all unsynced state, before graceful shutdown.
            recovered = Store()
            replay(io.BytesIO(images[published]), recovered)
            assert dict(recovered.items()) == {b"before": Value(b"one"), b"after": Value(b"two")}
    finally:
        await server.close()
