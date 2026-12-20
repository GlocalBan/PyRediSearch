"""Asynchronous snapshot + delta replication for a trusted local network."""

from __future__ import annotations

import asyncio
import logging
import ssl
from collections import deque
from collections.abc import Iterator
from contextlib import suppress
from typing import TYPE_CHECKING
from uuid import uuid4

from pyredisearch.persistence.codec import encode
from pyredisearch.persistence.journal import Ticket
from pyredisearch.protocol.resp import WRITE_CHUNK, Request, error
from pyredisearch.protocol.sync import (
    END,
    HELLO,
    OFFSET,
    manifest,
    read_manifest,
    read_record,
    read_snapshot,
    request_sync,
)
from pyredisearch.storage.store import CommandError, Effects, Store

if TYPE_CHECKING:
    from pyredisearch.server.commands import Database

MAX_HISTORY_FRAMES = 4096
MAX_HISTORY_BYTES = 16 << 20


class Feed:
    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        self.queue: deque[tuple[bytes, Ticket | None]] = deque()
        self.available = asyncio.Event()
        self.pending = 0

    def send(self, data: bytes, ticket: Ticket | None) -> None:
        if self.writer.is_closing():
            return
        if len(self.queue) >= MAX_HISTORY_FRAMES or self.pending + len(data) > MAX_HISTORY_BYTES:
            self.writer.transport.abort()
            return
        self.pending += len(data)
        self.queue.append((data, ticket))
        self.available.set()

    def write_ready(self, position: int, *, numbered: bool) -> int:
        """Send one bounded run without removing a frame still waiting for ACK."""
        parts: list[bytes] = []
        size = 0
        for _ in range(min(128, len(self.queue))):
            data, ticket = self.queue[0]
            if ticket is not None and not ticket.is_set():
                break
            length = len(data) + (OFFSET.size if numbered else 0)
            if size and size + length > WRITE_CHUNK:
                break
            self.queue.popleft()
            self.pending -= len(data)
            position += 1
            if numbered:
                parts.append(OFFSET.pack(position))
            parts.append(data)
            size += length
        if not self.queue:
            self.available.clear()
        if size > WRITE_CHUNK:
            # One large frame. Avoid copying it just to prepend its offset.
            for part in parts:
                self.writer.write(part)
        else:
            self.writer.write(b"".join(parts))
        return position

    async def drain(self) -> None:
        async with asyncio.timeout(5):
            await self.writer.drain()

    async def send_initial(self, frames: Iterator[bytes], position: int, *, numbered: bool) -> None:
        """Coalesce the snapshot or backlog, leaving live ticket boundaries intact."""
        pending: list[bytes] = []
        size = 0
        for seq, data in enumerate(frames, position + 1):
            prefix = OFFSET.pack(seq) if numbered else b""
            length = len(prefix) + len(data)
            if size and size + length > WRITE_CHUNK:
                self.writer.write(b"".join(pending))
                pending.clear()
                size = 0
            if length > WRITE_CHUNK:
                if prefix:
                    self.writer.write(prefix)
                self.writer.write(data)
            else:
                pending.extend((prefix, data))
                size += length
            if seq % 128 == 0 or self.writer.transport.get_write_buffer_size() > WRITE_CHUNK:
                if pending:
                    self.writer.write(b"".join(pending))
                    pending.clear()
                    size = 0
                await self.drain()
                await asyncio.sleep(0)
        if pending:
            self.writer.write(b"".join(pending))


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

    def follow(
        self, host: str, port: int, token: bytes | None = None, *, tls: ssl.SSLContext | None = None
    ) -> None:
        if self.db.journal or self.db.store.nodes or self.feeds or self.task:
            raise CommandError("ERR REPLICAOF requires an empty volatile node")
        if not 1 <= port <= 65535:
            raise CommandError("ERR invalid port")
        if token and not tls and host not in ("127.0.0.1", "::1"):
            raise CommandError("ERR refusing to send credentials without TLS off loopback")
        self.history = b""
        self.backlog.clear()
        self.offset = self.backlog_bytes = 0
        self.task = asyncio.create_task(self._follow(host, port, token, tls))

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
            await feed.send_initial(frames, position, numbered=bool(args))
            if args:
                writer.write(OFFSET.pack(target))
            writer.write(END)
            await feed.drain()
            while not writer.is_closing():
                if db.journal and db.journal.failed:
                    return
                if not feed.queue:
                    try:
                        async with asyncio.timeout(1):
                            await feed.available.wait()
                    except TimeoutError:
                        writer.write(OFFSET.pack(target) + END if args else END)
                        await feed.drain()
                        continue
                ticket = feed.queue[0][1]
                if ticket is not None:
                    await ticket.wait()
                if writer.is_closing() or (db.journal and db.journal.failed):
                    return
                target = feed.write_ready(target, numbered=bool(args))
                await feed.drain()
                if feed.queue:
                    await asyncio.sleep(0)
        finally:
            self.feeds.discard(feed)

    async def _follow(
        self, host: str, port: int, token: bytes | None, tls: ssl.SSLContext | None
    ) -> None:
        while True:
            try:
                async with asyncio.timeout(5):
                    reader, writer = await asyncio.open_connection(
                        host, port, ssl=tls, ssl_shutdown_timeout=2 if tls else None
                    )
                try:
                    await request_sync(reader, writer, self.history, self.offset, token)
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
        else:
            staging = Store(self.db.store.budget, clock=self.db.store.clock)
            async for record in read_snapshot(reader, target, count, staging.budget):
                staging.apply(record, check_budget=True)
                del record
            staging.expire_due()
            staging.invalidate = self.db.sessions.invalidate
            self.db.store = staging
            self.history, self.offset = history, target
            self.syncs += 1
            self.online = True

        # Only deltas and heartbeats remain. Keep reads locked during catch-up.
        while True:
            seq, effects = await read_record(reader)
            if effects is None:
                if seq != self.offset or (not self.online and seq != target):
                    raise ValueError("unexpected replication marker")
                if not self.online:
                    self.db.store.expire_due()
                    self.partials += 1
                    self.online = True
                continue
            if not self.online and self.offset >= target:
                raise ValueError("missing replication marker")
            if seq != self.offset + 1:
                raise ValueError("replication sequence mismatch")
            try:
                self.db.store.apply(effects, check_budget=True)
            except ValueError:
                # Retry with the current snapshot instead of replaying an unusable delta.
                self.history, self.offset = b"", 0
                raise
            del effects
            self.offset = seq
            self.deltas += 1
            if self.deltas % 128 == 0:
                await asyncio.sleep(0)
