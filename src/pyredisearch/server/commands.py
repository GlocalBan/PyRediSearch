"""Synchronous validation and execution. Replies are already RESP encoded."""

import time

from pyredisearch.access import NOAUTH, NOPERM, WRONGPASS, Access
from pyredisearch.observability.metrics import Metrics
from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import (
    MAX_FRAME,
    NIL,
    NULL_ARRAY,
    OK,
    PONG,
    Reply,
    Request,
    array,
    bulk,
    bulk_array,
    bulk_reply,
    error,
    integer,
    transaction_reply,
)
from pyredisearch.search.index import SearchLimit, SearchWork
from pyredisearch.search.query import SearchError
from pyredisearch.server.replication import Replication
from pyredisearch.server.sessions import Session, Sessions
from pyredisearch.storage.store import CommandError, Store, Value

WRONG_TYPE = "WRONGTYPE operation against a key holding the wrong kind of value"
ARITY = "ERR wrong number of arguments"
SYNTAX = "ERR syntax error"

# Counts exclude the command name. Key lengths are checked before any mutation.
EXPIRE_UNITS = {b"EXPIRE": b"EX", b"PEXPIRE": b"PX", b"EXPIREAT": b"EXAT", b"PEXPIREAT": b"PXAT"}
TTL_READS = {b"TTL", b"PTTL", b"EXPIRETIME", b"PEXPIRETIME"}
COUNTERS = {b"INCR": (1, 1), b"DECR": (1, 1), b"INCRBY": (2, 2), b"DECRBY": (2, 2)}
BATCH_WRITES = {b"MSET", b"MSETNX"}
ARITIES = {
    b"AUTH": (1, 2),
    b"REPLICAOF": (2, 2),
    b"CONFIG": (2, 2),
    b"PING": (0, 1),
    b"ECHO": (1, 1),
    b"QUIT": (0, 0),
    b"SELECT": (1, 1),
    b"CLIENT": (3, 3),
    b"FT.ADD": (2, 4),
    b"FT.DEL": (1, 1),
    b"FT.SEARCH": (1, 6),
    b"FT.SUGGEST": (1, 3),
    b"SET": (2, 6),
    b"GET": (1, 1),
    b"MGET": (1, 255),
    **COUNTERS,
    **dict.fromkeys(BATCH_WRITES, (2, 254)),
    b"GETDEL": (1, 1),
    b"GETEX": (1, 3),
    b"DEL": (1, 255),
    b"EXISTS": (1, 255),
    **dict.fromkeys(EXPIRE_UNITS, (2, 255)),
    **dict.fromkeys(TTL_READS, (1, 1)),
    b"PERSIST": (1, 1),
    b"DBSIZE": (0, 0),
    b"BGREWRITEAOF": (0, 0),
    b"INFO": (0, 1),
    b"WATCH": (1, 255),
    b"UNWATCH": (0, 0),
    b"MULTI": (0, 0),
    b"EXEC": (0, 0),
    b"DISCARD": (0, 0),
    b"PUBLISH": (2, 2),
    b"SUBSCRIBE": (1, 255),
    b"UNSUBSCRIBE": (0, 255),
}
WRITES = {
    b"FT.ADD",
    b"FT.DEL",
    b"SET",
    b"GETDEL",
    b"GETEX",
    b"PERSIST",
    b"DEL",
    *EXPIRE_UNITS,
    *BATCH_WRITES,
    *COUNTERS,
}


READ_COMMANDS = {
    b"CLIENT",
    b"DBSIZE",
    b"ECHO",
    b"EXISTS",
    b"FT.SEARCH",
    b"FT.SUGGEST",
    b"GET",
    b"MGET",
    b"INFO",
    b"PING",
    b"QUIT",
    b"SELECT",
    *TTL_READS,
}
WRITER_COMMANDS = (
    READ_COMMANDS
    | WRITES
    | {
        b"DISCARD",
        b"EXEC",
        b"MULTI",
        b"PUBLISH",
        b"SUBSCRIBE",
        b"UNSUBSCRIBE",
        b"WATCH",
        b"UNWATCH",
    }
)
PERMITTED = {b"default": READ_COMMANDS, b"writer": WRITER_COMMANDS, b"admin": set(ARITIES)}

KEY_COMMANDS = WRITES | {b"WATCH", b"GET", b"MGET", b"EXISTS", *TTL_READS}


def number(raw: bytes) -> int:
    if len(raw) > 20 or not raw.removeprefix(b"-").isdigit():
        raise CommandError("ERR expected integer")
    value = int(raw)
    if not -(1 << 63) <= value < 1 << 63:
        raise CommandError("ERR integer out of range")
    return value


def redis_integer(raw: bytes) -> int:
    # Redis accepts a canonical decimal representation, including zero but not -0.
    invalid = "ERR value is not an integer or out of range"
    try:
        value = number(raw)
    except CommandError:
        raise CommandError(invalid) from None
    if raw != str(value).encode():
        raise CommandError(invalid)
    return value


def validate(cmd: bytes, args: Request) -> None:
    bounds = ARITIES.get(cmd)
    if bounds is None:
        raise CommandError("ERR unknown command")
    if not bounds[0] <= len(args) <= bounds[1]:
        raise CommandError(ARITY)
    if cmd == b"FT.ADD" and len(args) == 3:
        raise CommandError(ARITY)
    if cmd in KEY_COMMANDS:
        if cmd in BATCH_WRITES:
            if len(args) % 2:
                raise CommandError(ARITY)
            keys = args[::2]
        elif cmd in {b"DEL", b"EXISTS", b"WATCH", b"MGET"}:
            keys = args
        else:
            if len(args[0]) > 1024:
                raise CommandError("ERR key too long")
            return
        if any(len(key) > 1024 for key in keys):
            raise CommandError("ERR key too long")


TX_EXCLUDED = {
    b"REPLICAOF",
    b"WATCH",
    b"UNWATCH",
    b"MULTI",
    b"QUIT",
    b"BGREWRITEAOF",
    b"PUBLISH",
    b"SUBSCRIBE",
    b"UNSUBSCRIBE",
}


class Database:
    def __init__(
        self,
        store: Store | None = None,
        journal: Journal | None = None,
        *,
        access: Access | None = None,
        max_search_work: int = 0,
    ) -> None:
        if max_search_work < 0:
            raise ValueError("negative search work limit")
        self.max_search_work = max_search_work
        self.search_limit_rejections = 0
        self.access = access
        self.journal = journal
        self.store = store or Store()
        self.commands = 0
        self.sessions = Sessions()
        self.store.invalidate = self.sessions.invalidate
        self.metrics = Metrics()
        self.replication = Replication(self)

    def deadline(
        self, duration: bytes, unit: bytes, *, positive: bool = False, now: int | None = None
    ) -> int:
        amount = redis_integer(duration)
        if positive and amount <= 0:
            raise CommandError("ERR invalid expire time")
        result = amount
        if unit in (b"EX", b"EXAT"):
            result *= 1000
            # Adding the current time can hide a signed millisecond underflow.
            if not -(1 << 63) <= result < 1 << 63:
                raise CommandError("ERR invalid expire time")
        if unit in (b"EX", b"PX"):
            result += self.store.clock() if now is None else now
        if not -(1 << 63) <= result < 1 << 63:
            raise CommandError("ERR invalid expire time")
        return result

    def counter(self, cmd: bytes, args: Request) -> bytes:
        delta = redis_integer(args[1]) if len(args) == 2 else 1
        if cmd in (b"DECR", b"DECRBY"):
            if delta == -(1 << 63):
                raise CommandError("ERR decrement would overflow")
            delta = -delta
        key = args[0]
        now = self.store.clock()
        old = self.store.get(key, now=now)
        if old and old.doc:
            raise CommandError(WRONG_TYPE)
        result = (redis_integer(old.data) if old else 0) + delta
        if not -(1 << 63) <= result < 1 << 63:
            raise CommandError("ERR increment or decrement would overflow")
        self.store.put(key, Value(str(result).encode(), until=old.until if old else 0), now=now)
        return integer(result)

    def get_strings(self, keys: Request) -> Reply:
        store = self.store
        now = store.clock()
        result: list[bytes | None] = []
        remaining = MAX_FRAME
        for key in keys:
            value = store.get(key, now=now)
            data = value.data if value is not None and not value.doc else None
            if data is not None:
                remaining -= len(data)
                if remaining < 0:
                    raise CommandError("ERR MGET reply exceeds payload limit")
            result.append(data)
        # Validate the entire response before changing recency or copying payloads.
        for key, data in zip(keys, result, strict=True):
            if data is not None:
                store.get(key, touch=True, now=now)
        return bulk_array(result, MAX_FRAME - remaining)

    def set_string(self, args: Request) -> Reply:
        key, data = args[:2]
        if len(args) == 2:
            self.store.put(key, Value(data))
            return OK
        now = self.store.clock()
        condition = b""
        keep = get = False
        until = 0
        options = iter(args[2:])
        for raw in options:
            option = raw.upper()
            if option in (b"NX", b"XX") and not condition:
                condition = option
            elif option == b"GET" and not get:
                get = True
            elif option == b"KEEPTTL" and not keep and not until:
                keep = True
            elif option in (b"EX", b"PX", b"EXAT", b"PXAT") and not keep and not until:
                duration = next(options, None)
                if duration is None:
                    raise CommandError(SYNTAX)
                until = self.deadline(duration, option, positive=True, now=now)
            else:
                raise CommandError(SYNTAX)

        old = self.store.get(key, now=now) if condition or keep or get else None
        if get and old and old.doc:
            raise CommandError(WRONG_TYPE)
        if (condition == b"NX" and old) or (condition == b"XX" and not old):
            return bulk_reply(old.data) if get and old else NIL
        if keep and old:
            until = old.until
        if until and until <= now:
            self.store.delete(key, now=now)
        else:
            self.store.put(key, Value(data, until=until), now=now)
        return bulk_reply(old.data if old else None) if get else OK

    def expire(self, cmd: bytes, args: Request) -> bytes:
        key = args[0]
        now = self.store.clock()
        until = self.deadline(args[1], EXPIRE_UNITS[cmd], now=now)
        if len(args) > 2:
            options = {raw.upper() for raw in args[2:]}
            if (
                not options <= {b"NX", b"XX", b"GT", b"LT"}
                or (b"NX" in options and len(options) > 1)
                or (b"GT" in options and b"LT" in options)
            ):
                raise CommandError(SYNTAX)
            current = self.store.get(key, now=now)
            if current is None:
                return integer(0)
            old = current.until
            # A persistent key has an infinite deadline for GT and LT.
            if (
                (b"NX" in options and old)
                or (b"XX" in options and not old)
                or (b"GT" in options and (not old or until <= old))
                or (b"LT" in options and old and until >= old)
            ):
                return integer(0)
        return integer(int(self.store.expire(key, until, now=now)))

    def info(self) -> bytes:
        s = self.store
        metrics = {
            **self.metrics.summary(),
            "role": "replica" if self.replication.task else "master",
            "connected_replicas": len(self.replication.feeds),
            "replica_link_up": int(self.replication.online),
            "replica_full_syncs": self.replication.syncs,
            "replica_partial_syncs": self.replication.partials,
            "replication_offset": self.replication.offset,
            "replication_backlog_frames": len(self.replication.backlog),
            "replication_backlog_bytes": self.replication.backlog_bytes,
            "replica_deltas": self.replication.deltas,
            "watched_keys": len(self.sessions.watches),
            "pubsub_channels": len(self.sessions.subscribers),
            "total_commands_processed": self.commands,
            "used_memory": s.used,
            "maxmemory": s.budget,
            "evicted_keys": s.evicted,
            "expired_keys": s.expired,
            "keys": len(s.nodes),
            "documents": len(s.index.docs),
            "terms": len(s.index.postings),
            "max_search_work": self.max_search_work,
            "search_limit_rejections": self.search_limit_rejections,
            "aof_enabled": int(self.journal is not None),
            "aof_queued_frames": self.journal.queue.qsize() if self.journal else 0,
            "aof_pending_bytes": self.journal.pending if self.journal else 0,
            "aof_current_size": self.journal.end if self.journal else 0,
            "aof_base_size": self.journal.base_size if self.journal else 0,
            "aof_auto_rewrite_min_bytes": self.journal.auto_rewrite_min_bytes
            if self.journal
            else 0,
            "aof_rewrites": self.journal.rewrites if self.journal else 0,
            "aof_rewrite_failures": self.journal.rewrite_failures if self.journal else 0,
            "aof_rewrite_status": self.journal.rewrite_status if self.journal else "off",
            "aof_fsync": self.journal.policy if self.journal else "off",
            "aof_failed": int(bool(self.journal and self.journal.failed)),
        }
        return bulk("".join(f"{k}:{v}\r\n" for k, v in metrics.items()).encode())

    def _authenticate(self, client: Session, args: Request) -> bytes:
        # Never transfer queued commands, watches or subscriptions across identities.
        self.sessions.disconnect(client)
        client.account = None
        if self.access is None:
            return error("ERR AUTH is disabled")
        account = self.access.authenticate(args)
        if account not in PERMITTED:
            client.auth_failures += 1
            if client.auth_failures >= 3:
                client.closing = True
            return WRONGPASS
        client.account = account
        client.auth_failures = 0
        return OK

    def execute(self, client: Session, request: Request) -> bytes:
        """Return contiguous RESP bytes for in-process callers."""
        result = self.reply(client, request[0].upper(), request[1:])
        return result if isinstance(result, bytes) else b"".join(result)

    def reply(self, client: Session, cmd: bytes, args: Request) -> Reply:
        """Dispatch an uppercased command after the transport checked journal state."""
        start = time.perf_counter_ns()
        self.commands += 1
        try:
            if cmd == b"AUTH":
                return self._authenticate(client, args)
            if self.access is not None and cmd != b"QUIT":
                if client.account is None:
                    return NOAUTH
                if cmd not in PERMITTED[client.account]:
                    if client.queued is not None:
                        client.invalid = True
                    return NOPERM
            validate(cmd, args)
            if self.replication.task:
                if cmd in WRITES or cmd in {
                    b"EXEC",
                    b"WATCH",
                    b"MULTI",
                    b"BGREWRITEAOF",
                    b"REPLICAOF",
                }:
                    raise CommandError("READONLY replica")
                if not self.replication.online and cmd not in {
                    b"CLIENT",
                    b"SELECT",
                    b"PING",
                    b"ECHO",
                    b"INFO",
                    b"QUIT",
                    b"DISCARD",
                    b"UNWATCH",
                }:
                    raise CommandError("MASTERDOWN synchronization required")
            if client.channels and cmd not in {b"PING", b"QUIT", b"SUBSCRIBE", b"UNSUBSCRIBE"}:
                raise CommandError("ERR command unavailable in subscription mode")
            if client.queued is not None and cmd not in (b"EXEC", b"DISCARD"):
                if cmd in TX_EXCLUDED:
                    raise CommandError("ERR command unavailable in MULTI")
                return client.queue(cmd, args)
            return self.run(client, cmd, args)
        except (CommandError, SearchError) as exc:
            if client.queued is not None:
                client.invalid = True
            return error(str(exc))
        finally:
            self.metrics.latencies.append(time.perf_counter_ns() - start)

    def transaction(self, client: Session, cmd: bytes) -> Reply:
        queued = client.queued
        if queued is None:
            raise CommandError("ERR EXEC or DISCARD without MULTI")
        clock = self.store.clock
        try:
            if cmd == b"DISCARD":
                return OK
            if client.invalid:
                return error("EXECABORT transaction discarded")
            # EXEC never yields. Pin the store clock for all paths, including
            # search and expiry under memory pressure, until the batch ends.
            instant = clock()
            self.store.clock = lambda: instant
            for key in client.watched:
                self.store.get(key)
            if client.dirty:
                return NULL_ARRAY
            output = []
            work = SearchWork(self.max_search_work)
            for action, args in queued:
                try:
                    output.append(self.run(client, action, args, work))
                except (CommandError, SearchError) as exc:
                    output.append(error(str(exc)))
            return transaction_reply(output)
        finally:
            self.store.clock = clock
            self.sessions.reset(client)

    def search(self, args: Request, work: SearchWork) -> bytes:
        self.store.expire_due()
        options = args[1:]
        scores = noaccents = False
        while options:
            option = options[0].upper()
            if option == b"WITHSCORES" and not scores:
                scores = True
            elif option == b"NOACCENTS" and not noaccents:
                noaccents = True
            else:
                break
            options = options[1:]
        offset, count = 0, 10
        if options:
            if len(options) != 3 or options[0].upper() != b"LIMIT":
                raise CommandError(SYNTAX)
            offset, count = number(options[1]), number(options[2])
        try:
            total, hits = self.store.index.search(
                args[0], offset, count, noaccents=noaccents, work=work
            )
        except SearchLimit:
            self.search_limit_rejections += 1
            raise
        result = [integer(total)]
        for key, score in hits:
            result.append(bulk(key))
            if scores:
                result.append(bulk(format(score, ".15g").encode()))
        return array(result)

    def run(
        self, client: Session, cmd: bytes, args: Request, work: SearchWork | None = None
    ) -> Reply:
        s = self.store
        now: int | None
        match cmd:
            case b"SET":
                return self.set_string(args)
            case b"GET" | b"GETEX" | b"GETDEL":
                key = args[0]
                now = s.clock() if cmd != b"GET" else None
                deadline = None
                if len(args) > 1:
                    unit = args[1].upper()
                    if len(args) == 3 and unit in EXPIRE_UNITS.values():
                        deadline = self.deadline(args[2], unit, positive=True, now=now)
                    elif len(args) != 2 or unit != b"PERSIST":
                        raise CommandError(SYNTAX)
                value = s.get(key, touch=True, now=now)
                if value is None:
                    return NIL
                if value.doc:
                    raise CommandError(WRONG_TYPE)
                if cmd == b"GETDEL":
                    s.delete(key, now=now)
                elif len(args) > 1:
                    s.expire(key, deadline, now=now)
                return bulk_reply(value.data)
            case b"REPLICAOF":
                if args[0] != b"127.0.0.1":
                    raise CommandError("ERR runtime REPLICAOF only permits loopback")
                self.replication.follow("127.0.0.1", number(args[1]))
                return OK
            case b"CONFIG" if args[0].upper() == b"GET":
                options = {b"appendonly": b"yes" if self.journal else b"no", b"save": b""}
                key = args[1].lower()
                return array((bulk(key), bulk(options[key]))) if key in options else array(())
            case b"WATCH":
                now = s.clock()
                for key in args:
                    s.get(key, now=now)
                self.sessions.watch(client, args)
                return OK
            case b"UNWATCH":
                self.sessions.reset(client)
                return OK
            case b"MULTI":
                client.queued = []
                return OK
            case b"DISCARD" | b"EXEC":
                return self.transaction(client, cmd)
            case b"SUBSCRIBE" | b"UNSUBSCRIBE":
                return self.sessions.subscription(client, cmd, args)
            case b"PUBLISH":
                return self.sessions.publish(args[0], args[1])
            case b"PING" if client.channels:
                return array((bulk(b"pong"), bulk(args[0] if args else b"")))
            case b"PING" | b"ECHO":
                return bulk_reply(args[0]) if args else PONG
            case b"QUIT":
                client.closing = True
                return OK
            case b"CLIENT" if args[0].upper() == b"SETINFO":
                return OK
            case b"SELECT" if args[0] == b"0":
                return OK
            case b"BGREWRITEAOF":
                if not self.journal:
                    raise CommandError("ERR AOF disabled")
                if not self.journal.compact(s):
                    raise CommandError("ERR rewrite in progress")
                return b"+Background append only file rewriting started\r\n"
            case b"INFO":
                return self.info()
            case b"DBSIZE":
                s.expire_due()
                return integer(len(s.nodes))
            case b"FT.SEARCH":
                return self.search(args, work or SearchWork(self.max_search_work))
            case b"FT.SUGGEST":
                s.expire_due()
                noaccents = len(args) > 1 and args[1].upper() == b"NOACCENTS"
                count_args = args[2:] if noaccents else args[1:]
                if len(count_args) > 1:
                    raise CommandError(SYNTAX)
                count = number(count_args[0]) if count_args else 10
                terms = s.index.trie.suggest(args[0], count, noaccents=noaccents)
                return array(map(bulk, terms))
            case b"FT.DEL":
                now = s.clock()
                value = s.get(args[0], now=now)
                if value and not value.doc:
                    raise CommandError(WRONG_TYPE)
                return integer(int(s.delete(args[0], now=now)))
            case _ if cmd in COUNTERS:
                return self.counter(cmd, args)
            case b"MGET":
                return self.get_strings(args)
            case b"MSET" | b"MSETNX":
                nx = cmd == b"MSETNX"
                applied = s.put_strings(zip(args[::2], args[1::2], strict=True), nx=nx)
                return integer(int(applied)) if nx else OK
            case b"FT.ADD":
                now = None
                until = 0
                if len(args) == 4:
                    unit = args[2].upper()
                    if unit not in (b"EX", b"PX"):
                        raise CommandError(SYNTAX)
                    now = s.clock()
                    until = self.deadline(args[3], unit, positive=True, now=now)
                s.put(args[0], Value(args[1], True, until), now=now)
                return OK
            case b"DEL":
                now = s.clock()
                return integer(sum(s.delete(key, now=now) for key in args))
            case b"EXISTS":
                now = s.clock()
                return integer(sum(s.get(key, now=now) is not None for key in args))
            case _ if cmd in EXPIRE_UNITS:
                return self.expire(cmd, args)
            case b"PERSIST":
                return integer(int(s.expire(args[0], None)))
            case _ if cmd in TTL_READS:
                now = s.clock()
                value = s.get(args[0], now=now)
                if not value or not value.until:
                    return integer(-1 if value else -2)
                ms = value.until if cmd.endswith(b"TIME") else value.until - now
                return integer(ms if cmd.startswith(b"P") else (ms + 500) // 1000)
        return error(SYNTAX)
