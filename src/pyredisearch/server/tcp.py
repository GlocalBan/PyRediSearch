import asyncio
import logging
from contextlib import suppress

from pyredisearch.persistence.codec import encode
from pyredisearch.protocol.resp import Parser, ProtocolError, error
from pyredisearch.server.commands import Database
from pyredisearch.server.sessions import Session

MAX_CLIENTS = 512
BATCH = 32
MAX_REPLY = 256 * 1024


class Server:
    def __init__(self, db: Database) -> None:
        self.db = db
        self.clients: dict[asyncio.Task[None], asyncio.StreamWriter] = {}
        self.timer: asyncio.Task[None] | None = None
        self.listener: asyncio.Server | None = None

    async def start(self, host: str = "127.0.0.1", port: int = 0) -> int:
        if self.db.journal:
            await self.db.journal.start(self.db.store)
        self.listener = await asyncio.start_server(self.accept, host, port, limit=65536)
        self.timer = asyncio.create_task(self.expire())
        return int(self.listener.sockets[0].getsockname()[1])

    async def expire(self) -> None:
        while True:
            await asyncio.sleep(0.05)
            self.db.store.expire_due(128)
            self.db.metrics.update(self.db.commands)

    def accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if len(self.clients) >= MAX_CLIENTS:
            writer.close()
            return
        task = asyncio.create_task(self.handle(reader, writer))
        self.clients[task] = writer
        task.add_done_callback(self.done)

    def done(self, task: asyncio.Task[None]) -> None:
        self.clients.pop(task, None)
        if not task.cancelled() and (exc := task.exception()):
            logging.error("TCP handler failed", exc_info=exc)

    async def close(self) -> None:
        if self.listener:
            self.listener.close()
        for writer in self.clients.values():
            writer.close()
        if self.clients:
            await asyncio.gather(*tuple(self.clients), return_exceptions=True)
        if self.listener:
            await self.listener.wait_closed()
        if self.timer:
            self.timer.cancel()
            await asyncio.gather(self.timer, return_exceptions=True)
        await self.db.replication.close()
        if self.db.journal:
            await self.db.journal.close()

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        parser = Parser()
        client = Session(writer)
        log = self.db.journal
        first = True
        try:
            while not client.closing:
                async with asyncio.timeout(None if client.channels else 120):
                    chunk = await reader.read(65536)
                if not chunk:
                    break
                parser.feed(chunk)
                while not client.closing:
                    out = bytearray()
                    incomplete = False
                    needs_barrier = False
                    try:
                        for _ in range(BATCH):
                            request = parser.pop()
                            if request is None:
                                incomplete = True
                                break
                            if first and request == (b"PY.SYNC",):
                                await self.db.replication.stream(reader, writer)
                                return
                            first = False
                            if log and request[0].upper() not in (
                                b"PING",
                                b"ECHO",
                                b"QUIT",
                                b"INFO",
                            ):
                                needs_barrier = True
                                while log.full and not log.failed:
                                    await log.barrier()
                                if log.failed:
                                    client.closing = True
                                    break
                            out.extend(self.db.execute(client, request))
                            if self.db.store.changes:
                                changes = self.db.store.take_changes()
                                frame = log.submit(changes) if log else b""
                                if self.db.replication.feeds:
                                    frame = frame or encode(changes)
                                    for feed in self.db.replication.feeds:
                                        feed.send(frame, log.tail if log else None)
                            if client.closing or len(out) >= MAX_REPLY:
                                break
                    except ProtocolError:
                        out.extend(error("ERR Protocol error"))
                        client.closing = True
                    if log and needs_barrier and not await log.barrier():
                        out = bytearray(error("MISCONF journal failed, restart required"))
                        client.closing = True
                    if out:
                        writer.write(out)
                        async with asyncio.timeout(10):
                            await writer.drain()
                    if incomplete:
                        break
                    await asyncio.sleep(0)
        except (ConnectionError, TimeoutError):
            pass
        finally:
            self.db.sessions.disconnect(client)
            writer.close()
            with suppress(ConnectionError, TimeoutError):
                async with asyncio.timeout(2):
                    await writer.wait_closed()
