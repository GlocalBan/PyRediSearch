"""A conservative model discards everything after the last completed sync.

This is deliberately independent of the host page cache. It does not simulate a
particular device, filesystem reordering, firmware failures or a physical outage.
"""

import asyncio
import io
import os
import threading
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
@pytest.mark.parametrize("fault", ["before_sync", "after_sync", "replace", "directory", "none"])
async def test_ack_after_rewrite_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    """A file sync saves bytes. Only a directory sync publishes the new inode."""
    path = tmp_path / "log"
    journal = Journal(path, "always")
    images: dict[int, bytes] = {}
    published = 0
    loop = asyncio.get_running_loop()
    snapshot_ready = asyncio.Event()
    release = threading.Event()

    def interrupt(*args: Path) -> None:
        raise OSError("injected rewrite failure")

    def save_data(stream: BinaryIO) -> None:
        inode = os.fstat(stream.fileno()).st_ino
        source = path if path.stat().st_ino == inode else journal.disk.tmp
        installing = source == journal.disk.tmp and inode in images
        if installing and fault == "before_sync":
            interrupt()
        sync(stream)
        images[inode] = source.read_bytes()
        if installing and fault == "after_sync":
            interrupt()
        if source == journal.disk.tmp and not installing:
            # Pause the snapshot worker while the live writer accepts a delta.
            loop.call_soon_threadsafe(snapshot_ready.set)
            assert release.wait(5)

    def save_name(file: Path) -> None:
        nonlocal published
        sync_directory(file)
        if file == path:
            published = file.stat().st_ino

    def recover(inode: int) -> dict[bytes, Value]:
        recovered = Store()
        replay(io.BytesIO(images[inode]), recovered)
        return dict(recovered.items())

    monkeypatch.setattr(disk_module, "sync", save_data)
    monkeypatch.setattr(disk_module, "sync_directory", save_name)
    server = Server(Database(journal=journal))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=3) as client:
            assert await client.set("before", "one")
            assert await client.set("stale", "old")
            original = published
            with monkeypatch.context() as patch:
                if fault == "replace":
                    patch.setattr(os, "replace", interrupt)
                elif fault == "directory":
                    patch.setattr(disk_module, "sync_directory", interrupt)
                command: Callable[[str], Awaitable[object]] = client.execute_command
                await command("BGREWRITEAOF")
                assert journal.rewrite
                try:
                    async with asyncio.timeout(3):
                        await snapshot_ready.wait()
                        assert await client.set("during", "delta")
                        assert await client.delete("stale") == 1
                finally:
                    release.set()
                await journal.rewrite
            assert journal.failed == (fault != "none")
            assert (path.stat().st_ino != original) == (fault in {"directory", "none"})
            assert (published != original) == (fault == "none")
            if journal.failed:
                with pytest.raises(ResponseError, match="MISCONF"):
                    await client.set("rejected", "x")
            expected = {b"before": Value(b"one"), b"during": Value(b"delta")}
            assert recover(published) == expected
            # Only a completed second sync can add the delta to the snapshot.
            (replacement,) = images.keys() - {original}
            snapshot = {b"before": Value(b"one"), b"stale": Value(b"old")}
            assert recover(replacement) == (snapshot if fault == "before_sync" else expected)
    finally:
        await server.close()

    # Restart while the new name may still be visible only in the OS cache.
    server = Server(Database(journal=Journal(path, "always")))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=3) as client:
            assert await client.get("before") == b"one"
            assert await client.get("during") == b"delta"
            assert await client.get("stale") is None
            assert await client.set("after", "two")
            # A second failure loses all unsynced state, before graceful shutdown.
            assert recover(published) == {**expected, b"after": Value(b"two")}
    finally:
        await server.close()
