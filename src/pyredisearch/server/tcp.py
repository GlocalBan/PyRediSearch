import asyncio
import logging
import ssl
from functools import partial
from time import monotonic

from pyredisearch.access import NOAUTH, WRONGPASS
from pyredisearch.protocol.resp import OK, Parser, ProtocolError, chunks, error
from pyredisearch.server.commands import Database
from pyredisearch.server.sessions import Session

MAX_CLIENTS = 512
FRAME_TIMEOUT = 10.0
CLOSE_TIMEOUT = 2.0
BATCH = 32
BATCH_SECONDS = 0.002
MAX_REPLY = 256 * 1024
MISCONF = error("MISCONF journal failed, restart required")
PUBSUB = (b"PUBLISH", b"SUBSCRIBE", b"UNSUBSCRIBE")
DIAGNOSTICS = (b"AUTH", b"PING", b"ECHO", b"QUIT", b"INFO")


async def write_parts(writer: asyncio.StreamWriter, parts: tuple[bytes, ...]) -> None:
    # One deadline covers the entire reply, even for a trickle reader.
    async with asyncio.timeout(10):
        for index, block in enumerate(chunks(parts), 1):
            writer.write(block)
            await writer.drain()
            if index % 16 == 0:
                await asyncio.sleep(0)


class Server:
    def __init__(self, db: Database) -> None:
        self.db = db
        self.clients: dict[asyncio.Task[None], asyncio.StreamWriter] = {}
        self.timer: asyncio.Task[None] | None = None
        self.idle_since: dict[asyncio.StreamWriter, float] = {}
        self.listener: asyncio.Server | None = None
        self.sync_listener: asyncio.Server | None = None

    @property
    def replication_port(self) -> int | None:
        if self.sync_listener and self.sync_listener.sockets:
            return int(self.sync_listener.sockets[0].getsockname()[1])
        return None

    async def start(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        replication_port: int | None = None,
        tls: ssl.SSLContext | None = None,
    ) -> int:
        if self.db.access and tls is None and host not in ("127.0.0.1", "::1"):
            raise ValueError("authenticated plaintext connections require a loopback address")

        async def listen(address: str, number: int, *, sync_only: bool) -> asyncio.Server:
            return await asyncio.start_server(
                partial(self.accept, sync_only=sync_only),
                address,
                number,
                start_serving=False,
                ssl=tls,
                ssl_handshake_timeout=5 if tls else None,
                ssl_shutdown_timeout=2 if tls else None,
            )

        if self.db.journal:
            await self.db.journal.start(self.db.store)
        try:
            self.listener = await listen(host, port, sync_only=False)
            if replication_port is not None:
                self.sync_listener = await listen("127.0.0.1", replication_port, sync_only=True)
                await self.sync_listener.start_serving()
            await self.listener.start_serving()
        except BaseException:
            await self.close()
            raise
        self.timer = asyncio.create_task(self.expire())
        return int(self.listener.sockets[0].getsockname()[1])

    async def expire(self) -> None:
        loop = asyncio.get_running_loop()
        next_scan = loop.time() + 1
        while True:
            await asyncio.sleep(0.05)
            self.db.store.expire_due(128)
            self.db.metrics.update(self.db.commands)
            now = loop.time()
            if now >= next_scan:
                next_scan = now + 1
                self.close_idle(now)
                if self.db.journal:
                    self.db.journal.compact(self.db.store, automatic=True)

    def close_idle(self, now: float) -> None:
        for writer, last in self.idle_since.items():
            if now - last >= 120:
                writer.close()

    def accept(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, sync_only: bool = False
    ) -> None:
        if len(self.clients) >= MAX_CLIENTS:
            writer.close()
            return
        task = asyncio.create_task(self.handle(reader, writer, sync_only=sync_only))
        self.clients[task] = writer
        task.add_done_callback(self.done)

    def done(self, task: asyncio.Task[None]) -> None:
        self.clients.pop(task, None)
        if not task.cancelled() and (exc := task.exception()):
            logging.error("TCP handler failed", exc_info=exc)

    async def close(self) -> None:
        listeners = [s for s in (self.listener, self.sync_listener) if s is not None]
        for listener in listeners:
            listener.close()
        for writer in self.clients.values():
            writer.close()
        # A peer that stopped reading can keep close() waiting for TCP forever.
        # Bound the socket flush without cancelling handlers waiting on the AOF.
        loop = asyncio.get_running_loop()
        aborts = [loop.call_later(CLOSE_TIMEOUT, s.abort_clients) for s in listeners]
        try:
            if self.clients:
                await asyncio.gather(*tuple(self.clients), return_exceptions=True)
            for listener in listeners:
                await listener.wait_closed()
        finally:
            for handle in aborts:
                handle.cancel()
        if self.timer:
            self.timer.cancel()
            await asyncio.gather(self.timer, return_exceptions=True)
        await self.db.replication.close()
        if self.db.journal:
            await self.db.journal.close()

    async def handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, sync_only: bool
    ) -> None:
        parser = Parser()
        client = Session(writer)
        log = self.db.journal
        first = True
        frame_deadline: float | None = None
        loop = asyncio.get_running_loop()
        try:
            while not client.closing:
                if parser.compact():
                    if frame_deadline is None:
                        frame_deadline = loop.time() + FRAME_TIMEOUT
                    try:
                        async with asyncio.timeout_at(frame_deadline):
                            chunk = await reader.read(65536)
                        if loop.time() >= frame_deadline:
                            raise TimeoutError
                    except TimeoutError:
                        self.db.metrics.request_timeouts += 1
                        writer.write(error("ERR request timeout"))
                        break
                else:
                    frame_deadline = None
                    if not client.channels:
                        self.idle_since[writer] = loop.time()
                    chunk = await reader.read(65536)
                    self.idle_since.pop(writer, None)
                if not chunk:
                    break
                parser.feed(chunk)
                del chunk
                while not client.closing:
                    deadline = monotonic() + BATCH_SECONDS
                    out = bytearray()
                    parts: tuple[bytes, ...] | None = None
                    incomplete = False
                    needs_barrier = False
                    bad_frame = False
                    requests = 0
                    try:
                        for _ in range(BATCH):
                            request = parser.pop()
                            if request is None:
                                incomplete = True
                                break
                            frame_deadline = None
                            if sync_only and first and self.db.access:
                                if request[0].upper() != b"AUTH":
                                    writer.write(NOAUTH)
                                    return
                                if self.db.access.authenticate(request[1:]) != b"replica":
                                    writer.write(WRONGPASS)
                                    return
                                if parser.compact():
                                    writer.write(error("ERR expected AUTH before PY.SYNC"))
                                    return
                                first = False
                                writer.write(OK)
                                continue
                            if sync_only or (first and request[0] == b"PY.SYNC"):
                                if not sync_only and (self.sync_listener or self.db.access):
                                    writer.write(error("NOPERM replication requires its own port"))
                                    return
                                if request[0] != b"PY.SYNC" or parser.compact():
                                    writer.write(error("ERR expected a single PY.SYNC"))
                                    return
                                await self.db.replication.stream(reader, writer, request[1:])
                                return
                            first = False
                            command = request[0].upper()
                            pubsub = False
                            if log:
                                requests += 1
                                diagnostic = command in DIAGNOSTICS
                                pubsub = command in PUBSUB
                                if pubsub:
                                    # Delivery cannot be undone. Resolve prior writes before
                                    # publishing or making a subscription visible to peers.
                                    await log.barrier()
                                while not diagnostic and log.full and not log.failed:
                                    await log.barrier()
                                if log.failed:
                                    self.db.sessions.disconnect(client)
                                    if not diagnostic:
                                        out.extend(MISCONF)
                                        del command
                                        continue
                                elif not diagnostic:
                                    needs_barrier = not pubsub
                            reply = self.db.reply(client, command, request[1:])
                            del command
                            if isinstance(reply, bytes):
                                out.extend(reply)
                            else:
                                parts = reply
                            del reply
                            if self.db.store.changes:
                                changes = self.db.store.take_changes()
                                frame = log.submit(changes) if log else b""
                                self.db.replication.publish(
                                    changes, frame, log.tail if log else None
                                )
                                del changes, frame
                            # Enqueue the subscription ACK before yielding to other senders.
                            if pubsub or parts is not None:
                                break
                            # A wide search can cost more than an entire batch of cheap commands.
                            if client.closing or len(out) >= MAX_REPLY or monotonic() >= deadline:
                                break
                    except ProtocolError:
                        bad_frame = True
                    if log and needs_barrier and not await log.barrier():
                        # Discard tentative replies without losing pipeline alignment at EXEC.
                        parts = None
                        out = bytearray(MISCONF * requests)
                        self.db.sessions.disconnect(client)
                    if bad_frame:
                        out.extend(error("ERR Protocol error"))
                        client.closing = True
                    if out:
                        writer.write(out)
                        if writer.transport.get_write_buffer_size():
                            async with asyncio.timeout(10):
                                await writer.drain()
                        else:
                            await writer.drain()
                    if parts is not None:
                        await write_parts(writer, parts)
                        del parts
                    del out
                    if incomplete:
                        break
                    await asyncio.sleep(0)
        except (ConnectionError, TimeoutError, ssl.SSLError):
            pass
        finally:
            self.idle_since.pop(writer, None)
            self.db.sessions.disconnect(client)
            writer.close()
            try:
                async with asyncio.timeout(CLOSE_TIMEOUT):
                    await writer.wait_closed()
            except TimeoutError:
                writer.transport.abort()
            except (ConnectionError, ssl.SSLError):
                pass
