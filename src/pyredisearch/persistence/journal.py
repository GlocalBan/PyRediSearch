"""A bounded, ordered group-commit queue. Only the event loop touches Futures."""

import asyncio
import logging
from pathlib import Path
from time import monotonic

from pyredisearch.persistence.codec import encode
from pyredisearch.persistence.disk import Disk, Snapshot, write_snapshot
from pyredisearch.storage.store import Effects, Store

type Ticket = asyncio.Future[bool]
type Job = tuple[bytes, Ticket]
MAX_PENDING = 32 << 20


class Journal:
    def __init__(self, path: Path, policy: str) -> None:
        if policy not in {"always", "everysec", "no"}:
            raise ValueError("unknown fsync policy")
        self.disk = Disk(path)
        self.policy = policy
        self.queue: asyncio.Queue[Job] = asyncio.Queue(4096)
        self.io = asyncio.Lock()
        self.worker: asyncio.Task[None] | None = None
        self.rewrite: asyncio.Task[None] | None = None
        self.tail: Ticket | None = None
        self.pending = self.end = self.syncs = 0
        self.failed = self.dirty = False
        self.last_sync = monotonic()
        self.rewrite_status = "idle"

    async def start(self, store: Store) -> None:
        self.end = await asyncio.to_thread(self.disk.open, store)
        self.worker = asyncio.create_task(self._write())

    @property
    def full(self) -> bool:
        return self.queue.full() or self.pending >= MAX_PENDING

    def submit(self, effects: Effects) -> bytes:
        frame = encode(effects)
        ticket: Ticket = asyncio.get_running_loop().create_future()
        self.queue.put_nowait((frame, ticket))
        self.pending += len(frame)
        self.tail = ticket
        return frame

    async def barrier(self) -> bool:
        ticket = self.tail
        if ticket and not ticket.done():
            await asyncio.shield(ticket)
        return not self.failed

    def compact(self, snapshot: Snapshot) -> None:
        if self.rewrite and not self.rewrite.done():
            raise RuntimeError("rewrite in progress")
        # Each queued byte is accounted for, including the batch inside to_thread.
        self.rewrite_status = "running"
        self.rewrite = asyncio.create_task(
            self._rewrite(snapshot, self.end + self.pending, self.tail)
        )

    async def _rewrite(self, snapshot: Snapshot, offset: int, target: Ticket | None) -> None:
        try:
            await asyncio.to_thread(write_snapshot, self.disk.tmp, snapshot)
            if target:
                await asyncio.shield(target)
            async with self.io:
                if self.failed:
                    self.rewrite_status = "failed"
                    return
                try:
                    self.end = await asyncio.to_thread(self.disk.install, offset)
                except OSError:
                    self.failed = True
                    raise
            self.rewrite_status = "ok"
        except OSError:
            self.rewrite_status = "failed"
            logging.exception("AOF rewrite failed")

    async def _batch(self) -> list[Job]:
        batch: list[Job] = []
        if self.policy == "everysec" and self.dirty:
            delay = max(0.0, self.last_sync + 1 - monotonic())
            try:
                async with asyncio.timeout(delay):
                    batch.append(await self.queue.get())
            except TimeoutError:
                return batch
        else:
            batch.append(await self.queue.get())
        while len(batch) < 512 and not self.queue.empty():
            batch.append(self.queue.get_nowait())
        return batch

    async def _write(self) -> None:
        while True:
            try:
                batch = await self._batch()
            except asyncio.QueueShutDown:
                return
            count = sum(len(frame) for frame, _ in batch)
            async with self.io:
                if not self.failed:
                    durable = self.policy == "always" or (
                        self.policy == "everysec" and monotonic() >= self.last_sync + 1
                    )
                    try:
                        await asyncio.to_thread(
                            self.disk.append, [item[0] for item in batch], durable
                        )
                        self.end += count
                        self.dirty = not durable
                        if durable:
                            self.last_sync = monotonic()
                            self.syncs += 1
                    except OSError:
                        logging.exception("AOF append or sync failed")
                        self.failed = True
                self.pending -= count
            for _, ticket in batch:
                ticket.set_result(not self.failed)
                self.queue.task_done()

    async def close(self) -> None:
        self.queue.shutdown()
        try:
            if self.worker:
                await self.worker
            if self.rewrite:
                await self.rewrite
            if self.dirty and not self.failed and self.policy != "no":
                await asyncio.to_thread(self.disk.append, [], True)
        finally:
            await asyncio.to_thread(self.disk.close)
