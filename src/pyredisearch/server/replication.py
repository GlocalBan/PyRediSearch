"""Asynchronous snapshot + delta replication for a trusted local network."""

from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from typing import TYPE_CHECKING

from pyredisearch.persistence.codec import HEADER, decode, encode, unpack_header
from pyredisearch.persistence.journal import Ticket
from pyredisearch.protocol.resp import encode as request
from pyredisearch.protocol.resp import error
from pyredisearch.storage.store import CommandError, Store

if TYPE_CHECKING:
    from pyredisearch.server.commands import Database

HELLO = b"+PYRSYNC1\r\n"
END = bytes(HEADER.size)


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
        self.syncs = self.deltas = 0

    def follow(self, host: str, port: int) -> None:
        if self.db.journal or self.db.store.nodes or self.feeds or self.task:
            raise CommandError("ERR REPLICAOF requires an empty volatile node")
        if not 1 <= port <= 65535:
            raise CommandError("ERR invalid port")
        self.task = asyncio.create_task(self._follow(host, port))

    async def close(self) -> None:
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)

    async def stream(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.task or len(self.feeds) >= 4:
            writer.write(error("ERR upstream unavailable"))
            await writer.drain()
            return
        feed = Feed(writer)
        db = self.db
        db.store.expire_due()
        snapshot = tuple(db.store.items())
        self.feeds.add(feed)
        try:
            if db.journal and not await db.journal.barrier():
                return
            writer.write(HELLO)
            for i, item in enumerate(snapshot):
                writer.write(encode((item,)))
                if i % 128 == 127 or writer.transport.get_write_buffer_size() > 65536:
                    await feed.drain()
                    await asyncio.sleep(0)
            del snapshot
            writer.write(END)
            await feed.drain()
            while not writer.is_closing() and not reader.at_eof():
                if db.journal and db.journal.failed:
                    return
                try:
                    async with asyncio.timeout(1):
                        data, ticket = await feed.queue.get()
                except TimeoutError:
                    writer.write(END)
                else:
                    feed.pending -= len(data)
                    if ticket is not None:
                        await ticket.wait()
                        if db.journal and db.journal.failed:
                            return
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
                    writer.write(request((b"PY.SYNC",)))
                    await writer.drain()
                    await self._receive(reader)
                finally:
                    self.online = False
                    writer.close()
                    with suppress(OSError):
                        await writer.wait_closed()
            except (TimeoutError, OSError, EOFError, ValueError) as exc:
                logging.warning("Replication link down (%s), requesting a new snapshot", exc)
            await asyncio.sleep(0.5)

    async def _receive(self, reader: asyncio.StreamReader) -> None:
        staging = Store(self.db.store.budget)
        async with asyncio.timeout(5):
            if await reader.readexactly(len(HELLO)) != HELLO:
                raise ValueError("invalid upstream handshake")
        records = 0
        while True:
            async with asyncio.timeout(6):
                raw = await reader.readexactly(HEADER.size)
                if raw == END:
                    if not self.online:
                        staging.expire_due()
                        staging.invalidate = self.db.sessions.invalidate
                        self.db.store = staging
                        self.online = True
                        self.syncs += 1
                    continue
                length, crc = unpack_header(raw)
                data = await reader.readexactly(length)
            staging.apply(decode(data, crc))
            if staging.used > staging.budget:
                staging.expire_due()
                if staging.used > staging.budget:
                    raise ValueError("insufficient replica memory")
            if self.online:
                self.deltas += 1
            records += 1
            if records % 128 == 0:
                await asyncio.sleep(0)
