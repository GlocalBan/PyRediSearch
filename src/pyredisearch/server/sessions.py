"""Connection-scoped transactions, watch invalidation and best-effort Pub/Sub."""

import asyncio
from dataclasses import dataclass, field

from pyredisearch.protocol.resp import Request, array, bulk, integer
from pyredisearch.storage.store import CommandError


@dataclass(slots=True, eq=False)
class Session:
    writer: asyncio.StreamWriter | None = None
    closing: bool = False
    account: bytes | None = None
    auth_failures: int = 0
    watched: set[bytes] = field(default_factory=set)
    channels: set[bytes] = field(default_factory=set)
    dirty: bool = False
    queued: list[tuple[bytes, Request]] | None = None
    invalid: bool = False
    queued_bytes: int = 0

    def queue(self, cmd: bytes, args: Request) -> bytes:
        assert self.queued is not None
        self.queued_bytes += len(cmd) + sum(map(len, args))
        if len(self.queued) >= 16 or self.queued_bytes > 2 << 20:
            raise CommandError("ERR transaction limit exceeded")
        self.queued.append((cmd, args))
        return b"+QUEUED\r\n"


class Sessions:
    def __init__(self) -> None:
        self.watches: dict[bytes, set[Session]] = {}
        self.subscribers: dict[bytes, set[Session]] = {}

    def invalidate(self, key: bytes) -> None:
        for client in self.watches.get(key, ()):
            client.dirty = True

    def watch(self, client: Session, keys: Request) -> None:
        if len(client.watched.union(keys)) > 256:
            raise CommandError("ERR too many watched keys")
        for key in keys:
            client.watched.add(key)
            self.watches.setdefault(key, set()).add(client)

    def reset(self, client: Session) -> None:
        for key in client.watched:
            watchers = self.watches[key]
            watchers.remove(client)
            if not watchers:
                del self.watches[key]
        client.watched.clear()
        client.dirty = client.invalid = False
        client.queued = None
        client.queued_bytes = 0

    def disconnect(self, client: Session) -> None:
        self.reset(client)
        for key in tuple(client.channels):
            self._unsubscribe(client, key)

    def _unsubscribe(self, client: Session, key: bytes) -> None:
        if key in client.channels:
            client.channels.remove(key)
            subscribers = self.subscribers[key]
            subscribers.remove(client)
            if not subscribers:
                del self.subscribers[key]

    def subscription(self, client: Session, cmd: bytes, args: Request) -> bytes:
        if any(len(key) > 1024 for key in args):
            raise CommandError("ERR channel too long")
        subscribe = cmd == b"SUBSCRIBE"
        if subscribe and len(client.channels.union(args)) > 256:
            raise CommandError("ERR too many subscriptions")
        keys = args or tuple(sorted(client.channels))
        if not keys:
            return array((bulk(b"unsubscribe"), bulk(None), integer(0)))
        result = bytearray()
        for key in keys:
            if subscribe:
                client.channels.add(key)
                self.subscribers.setdefault(key, set()).add(client)
            else:
                self._unsubscribe(client, key)
            result.extend(array((bulk(cmd.lower()), bulk(key), integer(len(client.channels)))))
        return bytes(result)

    def publish(self, key: bytes, message: bytes) -> bytes:
        count = 0
        packet = array((bulk(b"message"), bulk(key), bulk(message)))
        for sub in self.subscribers.get(key, ()):
            writer = sub.writer
            if not writer or writer.is_closing():
                continue
            if writer.transport.get_write_buffer_size() >= 1 << 20:
                writer.transport.abort()
                continue
            writer.write(packet)
            count += 1
        return integer(count)
