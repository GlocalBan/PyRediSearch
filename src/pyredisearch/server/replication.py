"""Asynchronous snapshot + delta replication for a trusted local network."""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import Iterator
from contextlib import suppress
from typing import TYPE_CHECKING
from uuid import uuid4

from pyredisearch.persistence.codec import encode
from pyredisearch.persistence.journal import Ticket
from pyredisearch.protocol.resp import Request, error
from pyredisearch.protocol.resp import encode as request
from pyredisearch.protocol.sync import END, HELLO, OFFSET, manifest, read_manifest, read_record
from pyredisearch.storage.store import CommandError, Effects, Store

if TYPE_CHECKING:
    from pyredisearch.server.commands import Database

MAX_HISTORY_FRAMES = 4096
MAX_HISTORY_BYTES = 16 << 20


class Feed:
    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        self.queue: asyncio.Queue[tuple[bytes, Ticket | None]] = asyncio.Queue(4096)
        self.pending = 0

    def send(self, data: bytes, ticket: Ticket | None) -> None:
        if self.writer.is_closing():
            return
        if self.queue.full() or self.pending + len(data) > 16 << 20:
            self.writer.transport.abort()
            return
        self.pending += len(data)
        self.queue.put_nowait((data, ticket))

    async def drain(self) -> None:
        async with asyncio.timeout(5):
            await self.writer.drain()


class Replication:
    def __init__(self, db: Database) -> None:
        self.db = db
        self.feeds: set[Feed] = set()
        self.task: asyncio.Task[None] | None = None
        self.online = False
        self.syncs = self.partials = self.deltas = 0
        self.history = b""
        self.offset = self.backlog_bytes = 0
        self.backlog: deque[bytes] = deque()

    def publish(self, changes: Effects, frame: bytes, ticket: Ticket | None) -> None:
        self.offset += 1
        if not self.history and not self.feeds:
            return
        frame = frame or encode(changes)
        if self.history:
            self.backlog.append(frame)
            self.backlog_bytes += len(frame)
            while len(self.backlog) > MAX_HISTORY_FRAMES or self.backlog_bytes > MAX_HISTORY_BYTES:
                self.backlog_bytes -= len(self.backlog.popleft())
        for feed in self.feeds:
            feed.send(frame, ticket)

    def follow(self, host: str, port: int) -> None:
        if self.db.journal or self.db.store.nodes or self.feeds or self.task:
            raise CommandError("ERR REPLICAOF requires an empty volatile node")
        if not 1 <= port <= 65535:
            raise CommandError("ERR invalid port")
        self.history = b""
        self.backlog.clear()
        self.offset = self.backlog_bytes = 0
        self.task = asyncio.create_task(self._follow(host, port))

    async def close(self) -> None:
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)

    async def stream(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, args: Request
    ) -> None:
        # After the handshake the link is one-way. Release its queue immediately
        # on disconnect, even while the sender is waiting for an idle heartbeat.
        sender = asyncio.create_task(self._send(writer, args))
        closed = asyncio.create_task(reader.read(1))
        try:
            await asyncio.wait((sender, closed), return_when=asyncio.FIRST_COMPLETED)
            if sender.done():
                sender.result()
        finally:
            sender.cancel()
            closed.cancel()
            await asyncio.gather(sender, closed, return_exceptions=True)

    async def _send(self, writer: asyncio.StreamWriter, args: Request) -> None:
        if self.task or len(self.feeds) >= 4:
            writer.write(error("ERR upstream unavailable"))
            await writer.drain()
            return
        partial = False
        target = self.offset
        if args:
            if len(args) != 2 or len(args[0]) not in (0, 16) or len(args[1]) != OFFSET.size:
                writer.write(error("ERR invalid replication cursor"))
                await writer.drain()
                return
            # Allocate a history only after the first resumable connection.
            if not self.history:
                self.history = uuid4().bytes
            (previous,) = OFFSET.unpack(args[1])
            missed = target - previous
            partial = args[0] == self.history and 0 <= missed <= len(self.backlog)

        db = self.db
        frames: Iterator[bytes]
        if partial:
            count = missed
            frames = iter(tuple(self.backlog)[len(self.backlog) - count :])
            position = previous
        else:
            db.store.expire_due()
            snapshot = tuple(db.store.items())
            count = len(snapshot)
            frames = (encode((item,)) for item in snapshot)
            del snapshot
            position = 0
        # No suspension between selecting the cut and subscribing to subsequent writes.
        feed = Feed(writer)
        self.feeds.add(feed)
        try:
            if db.journal and not await db.journal.barrier():
                return
            writer.write(manifest(partial, self.history, target, count) if args else HELLO)
            for i, data in enumerate(frames, position + 1):
                if args:
                    writer.write(OFFSET.pack(i))
                writer.write(data)
                if i % 128 == 0 or writer.transport.get_write_buffer_size() > 65536:
                    await feed.drain()
                    await asyncio.sleep(0)
            if args:
                writer.write(OFFSET.pack(target))
            writer.write(END)
            await feed.drain()
            while not writer.is_closing():
                if db.journal and db.journal.failed:
                    return
                try:
                    async with asyncio.timeout(1):
                        data, ticket = await feed.queue.get()
                except TimeoutError:
                    data = END
                else:
                    feed.pending -= len(data)
                    if ticket is not None:
                        await ticket.wait()
                        if db.journal and db.journal.failed:
                            return
                    target += 1
                if args:
                    writer.write(OFFSET.pack(target))
                writer.write(data)
                await feed.drain()
        finally:
            self.feeds.discard(feed)

    async def _follow(self, host: str, port: int) -> None:
        while True:
            try:
                async with asyncio.timeout(5):
                    reader, writer = await asyncio.open_connection(host, port)
                try:
                    writer.write(request((b"PY.SYNC", self.history, OFFSET.pack(self.offset))))
                    await writer.drain()
                    await self._receive(reader)
                finally:
                    self.online = False
                    writer.close()
                    with suppress(OSError):
                        await writer.wait_closed()
            except (TimeoutError, OSError, EOFError, ValueError) as exc:
                logging.warning("Replication link down (%s), reconnecting", exc)
            await asyncio.sleep(0.5)

    async def _receive(self, reader: asyncio.StreamReader) -> None:
        partial, history, target, count = await read_manifest(reader)
        if partial:
            if not self.history or history != self.history or self.offset + count != target:
                raise ValueError("replication cursor mismatch")
            staging = self.db.store  # Reads remain disabled until the whole gap is closed.
        else:
            staging = Store(self.db.store.budget, clock=self.db.store.clock)
        records = 0
        while True:
            seq, effects = await read_record(reader)
            if effects is None:
                if count or seq != (self.offset if self.online else target):
                    raise ValueError("unexpected replication marker")
                if not self.online:
                    staging.expire_due()
                    if partial:
                        self.partials += 1
                    else:
                        staging.invalidate = self.db.sessions.invalidate
                        self.db.store = staging
                        self.history, self.offset = history, target
                        self.syncs += 1
                    self.online = True
                continue
            if not self.online and not count:
                raise ValueError("missing replication marker")
            delta = partial or self.online
            if seq != (self.offset if delta else records) + 1:
                raise ValueError("replication sequence mismatch")
            try:
                staging.apply(effects)
                if staging.used > staging.budget:
                    staging.expire_due()
                    if staging.used > staging.budget:
                        raise ValueError("insufficient replica memory")
            except ValueError:
                if delta:
                    # apply() may already have modified this store. Require a clean snapshot.
                    self.history, self.offset = b"", 0
                raise
            if delta:
                self.offset = seq
                self.deltas += 1
            if not self.online:
                count -= 1
            records += 1
            if records % 128 == 0:
                await asyncio.sleep(0)
