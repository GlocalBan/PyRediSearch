"""A bounded, ordered group-commit queue. Only the event loop touches Events."""

import asyncio
import logging
import zlib
from dataclasses import dataclass
from pathlib import Path
from time import monotonic

from pyredisearch.persistence.codec import encode
from pyredisearch.persistence.disk import Disk, Snapshot, verify_snapshot, write_snapshot
from pyredisearch.storage.store import Effects, Store

type Ticket = asyncio.Event
MAX_PENDING = 32 << 20


async def _finish_io[T](task: asyncio.Task[T]) -> T:
    """Defer caller cancellation until the worker relinquishes disk ownership."""
    cancelled = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as exc:
            cancelled = exc
    result = task.result()
    if cancelled is not None:
        raise cancelled
    return result


@dataclass(slots=True)
class RewriteDelta:
    start: int
    checksum: int = 0

    def include(self, position: int, batch: list[bytes]) -> None:
        # A queued batch can span the cut. Only complete frames after it count.
        for frame in batch:
            if position >= self.start:
                self.checksum = zlib.crc32(frame, self.checksum)
            position += len(frame)


class Journal:
    def __init__(self, path: Path, policy: str, *, auto_rewrite_min_bytes: int = 0) -> None:
        if policy not in {"always", "everysec", "no"}:
            raise ValueError("unknown fsync policy")
        if auto_rewrite_min_bytes < 0:
            raise ValueError("negative auto rewrite threshold")
        self.auto_rewrite_min_bytes = auto_rewrite_min_bytes
        self.base_size = self.rewrites = self.rewrite_failures = 0
        self.retry_after = 0.0
        self.disk = Disk(path)
        self.policy = policy
        self.queue: asyncio.Queue[bytes] = asyncio.Queue(4096)
        self.io = asyncio.Lock()
        self.worker: asyncio.Task[None] | None = None
        self._closing: asyncio.Task[None] | None = None
        self.rewrite: asyncio.Task[None] | None = None
        self.delta: RewriteDelta | None = None
        self.tail: Ticket | None = None
        self.pending = self.end = self.syncs = 0
        self.failed = self.dirty = False
        self.last_sync = monotonic()
        self.rewrite_status = "idle"

    async def start(self, store: Store) -> None:
        opening = asyncio.create_task(asyncio.to_thread(self.disk.open, store))
        try:
            self.end = self.base_size = await _finish_io(opening)
        except asyncio.CancelledError:
            if not opening.cancelled():
                await _finish_io(asyncio.create_task(asyncio.to_thread(self.disk.close)))
            raise
        self.worker = asyncio.create_task(self._write())

    @property
    def full(self) -> bool:
        return self.queue.full() or self.pending >= MAX_PENDING

    def submit(self, effects: Effects) -> bytes:
        frame = encode(effects)
        # One event per batch. From the first get until the batch is drained
        # there is no suspension point, so all queued frames share one fence.
        if self.queue.empty():
            self.tail = asyncio.Event()
        self.queue.put_nowait(frame)
        self.pending += len(frame)
        return frame

    async def barrier(self) -> bool:
        ticket = self.tail
        if ticket and not ticket.is_set():
            await ticket.wait()
        return not self.failed

    def compact(self, store: Store, *, automatic: bool = False) -> bool:
        if self.failed or (self.rewrite and not self.rewrite.done()):
            return False
        if automatic and (
            not self.auto_rewrite_min_bytes
            or self.end < max(self.auto_rewrite_min_bytes, self.base_size * 2)
            or monotonic() < self.retry_after
        ):
            return False
        # Capture a live image and the exact corresponding offset without yielding.
        store.expire_due()
        snapshot = tuple(store.items())
        # Each queued byte is accounted for, including the batch inside to_thread.
        self.rewrite_status = "running"
        self.delta = RewriteDelta(self.end + self.pending)
        self.rewrite = asyncio.create_task(self._rewrite(snapshot, self.delta, self.tail))
        return True

    async def _rewrite(
        self, snapshot: Snapshot, delta: RewriteDelta, target: Ticket | None
    ) -> None:
        try:
            await asyncio.to_thread(write_snapshot, self.disk.tmp, snapshot)
            verified = await asyncio.to_thread(verify_snapshot, self.disk.tmp, snapshot)
            del snapshot
            if target:
                await target.wait()
            async with self.io:
                if self.failed:
                    self.rewrite_status = "failed"
                    return
                try:
                    self.end = self.base_size = await asyncio.to_thread(
                        self.disk.install, delta.start, verified, self.end, delta.checksum
                    )
                except OSError:
                    self.failed = True
                    raise
            self.rewrites += 1
            self.retry_after = 0.0
            self.rewrite_status = "ok"
        except OSError:
            self.rewrite_status = "failed"
            logging.exception("AOF rewrite failed")
        finally:
            self.delta = None
            if self.rewrite_status == "failed":
                self.rewrite_failures += 1
                self.retry_after = monotonic() + 60

    async def _batch(self) -> list[bytes]:
        batch: list[bytes] = []
        if self.policy == "everysec" and self.dirty and not self.failed:
            delay = max(0.0, self.last_sync + 1 - monotonic())
            try:
                async with asyncio.timeout(delay):
                    batch.append(await self.queue.get())
            except TimeoutError:
                return batch
        else:
            batch.append(await self.queue.get())
        while not self.queue.empty():
            batch.append(self.queue.get_nowait())
        return batch

    def _append(
        self,
        batch: list[bytes],
        durable: bool,
        position: int,
        count: int,
        delta: RewriteDelta | None,
    ) -> None:
        # Accumulate from immutable input in the I/O worker. The install reads
        # the checksum under the same lock, never including pending writes.
        if delta is not None:
            delta.include(position, batch)
        self.disk.check_end(position)
        self.disk.append(batch, durable)
        self.disk.check_end(position + count)

    async def _write(self) -> None:
        while True:
            try:
                batch = await self._batch()
            except asyncio.QueueShutDown:
                return
            ticket = self.tail if batch else None
            count = sum(map(len, batch))
            async with self.io:
                if not self.failed:
                    durable = self.policy == "always" or (
                        self.policy == "everysec" and monotonic() >= self.last_sync + 1
                    )
                    try:
                        await asyncio.to_thread(
                            self._append, batch, durable, self.end, count, self.delta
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
            if ticket:
                ticket.set()
            # Iterating frames would retain the last one across the next queue wait.
            for _ in range(len(batch)):
                self.queue.task_done()
            del batch

    async def close(self) -> None:
        if self._closing is None:
            self.queue.shutdown()
            self._closing = asyncio.create_task(self._drain_and_close())
        await _finish_io(self._closing)

    async def _drain_and_close(self) -> None:
        try:
            if self.worker:
                await self.worker
            if self.rewrite:
                await self.rewrite
            if self.dirty and not self.failed and self.policy != "no":
                # Use the same path and length checks as the idle sync.
                try:
                    await asyncio.to_thread(self._append, [], True, self.end, 0, None)
                except OSError:
                    self.failed = True
                    raise
                self.dirty = False
                self.syncs += 1
        finally:
            await asyncio.to_thread(self.disk.close)
