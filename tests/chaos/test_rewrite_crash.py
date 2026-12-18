"""Stop our own child at real file handover boundaries and inspect the reopened log."""

import asyncio
import multiprocessing
import os
import signal
from collections.abc import Callable
from multiprocessing.connection import Connection
from pathlib import Path
from typing import BinaryIO
from unittest.mock import patch

import pytest
from redis import Redis

from pyredisearch.persistence import disk, journal
from pyredisearch.persistence.disk import Disk, Snapshot
from pyredisearch.persistence.journal import Journal
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store, Value


def run_child(path: Path, stage: str, control: Connection) -> None:
    log = Journal(path, "always")
    snapshot, sync, replace, directory = (
        disk.write_snapshot,
        disk.sync,
        os.replace,
        disk.sync_directory,
    )

    def pause(at: str) -> None:
        # Only the worker thread blocks. The parent observes TCP ACKs independently.
        if at == "snapshot" or at == stage:
            control.send(at)
            control.recv()

    def take_image(file: Path, items: Snapshot) -> None:
        snapshot(file, items)
        pause("snapshot")

    def sync_file(stream: BinaryIO) -> None:
        # The first sync creates the image, the second includes the live delta.
        if Path(stream.name) == log.disk.tmp and stream.readable():
            pause("before_delta_sync")
            sync(stream)
            pause("after_delta_sync")
        else:
            sync(stream)

    def rename(src: Path, dest: Path) -> None:
        pause("before_replace")
        replace(src, dest)
        pause("after_replace")

    def publish(file: Path) -> None:
        directory(file)
        pause("after_directory_sync")

    async def serve() -> None:
        server = Server(Database(journal=log))
        port = await server.start()
        with (
            patch.object(journal, "write_snapshot", take_image),
            patch.object(disk, "sync", sync_file),
            patch.object(os, "replace", rename),
            patch.object(disk, "sync_directory", publish),
        ):
            await asyncio.to_thread(control.send, port)
            await asyncio.Event().wait()

    asyncio.run(serve())


@pytest.mark.chaos
@pytest.mark.parametrize(
    "stage",
    [
        "snapshot",
        "before_delta_sync",
        "after_delta_sync",
        "before_replace",
        "after_replace",
        "after_directory_sync",
    ],
)
def test_sigkill_at_rewrite_boundaries(tmp_path: Path, stage: str) -> None:
    path = tmp_path / "history"
    ctx = multiprocessing.get_context("spawn")
    parent, worker = ctx.Pipe()
    proc = ctx.Process(target=run_child, args=(path, stage, worker))
    proc.start()
    worker.close()
    try:
        assert parent.poll(10)
        port = parent.recv()
        original = path.stat().st_ino
        with Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=5) as client:
            call: Callable[..., object] = client.execute_command
            assert client.set("stable", b"\xff")
            assert client.set("overwrite", "before")
            assert call("FT.ADD", "stale", "old") == b"OK"
            assert call("BGREWRITEAOF")
            assert parent.poll(5) and parent.recv() == "snapshot"
            with client.pipeline() as tx:
                tx.set("overwrite", "after")
                tx.delete("stale")
                tx.execute_command("FT.ADD", b"\x00doc", "Hà Nội")
                assert tx.execute() == [True, 1, b"OK"]
            if stage != "snapshot":
                parent.send("resume")
                assert parent.poll(5) and parent.recv() == stage
            proc.kill()
            proc.join(5)
            assert proc.exitcode == -signal.SIGKILL
    finally:
        if proc.is_alive():
            proc.kill()
            proc.join(5)
        parent.close()
        proc.close()

    changed = stage in ("after_replace", "after_directory_sync")
    assert (path.stat().st_ino != original) == changed
    recovered, log = Store(), Disk(path)
    assert log.tmp.exists() != changed
    log.open(recovered)
    try:
        assert not log.tmp.exists()
        assert dict(recovered.items()) == {
            b"stable": Value(b"\xff"),
            b"overwrite": Value(b"after"),
            b"\x00doc": Value("Hà Nội".encode(), True),
        }
        assert recovered.index.search(b"old") == (0, [])
        total, hits = recovered.index.search(b"ha noi", noaccents=True)
        assert total == 1 and hits[0][0] == b"\x00doc"
    finally:
        log.close()
