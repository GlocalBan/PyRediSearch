"""Synchronous validation and execution. Replies are already RESP encoded."""

from dataclasses import dataclass

from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import OK, PONG, Request, array, bulk, error, integer
from pyredisearch.search.query import SearchError
from pyredisearch.storage.store import CommandError, Store, Value

WRONG_TYPE = "WRONGTYPE operation against a key holding the wrong kind of value"
ARITY = "ERR wrong number of arguments"
SYNTAX = "ERR syntax error"

# Counts exclude the command name. Key lengths are checked before any mutation.
ARITIES = {
    b"PING": (0, 1),
    b"ECHO": (1, 1),
    b"QUIT": (0, 0),
    b"SELECT": (1, 1),
    b"CLIENT": (3, 3),
    b"FT.ADD": (2, 4),
    b"FT.DEL": (1, 1),
    b"FT.SEARCH": (1, 5),
    b"FT.SUGGEST": (1, 2),
    b"SET": (2, 4),
    b"GET": (1, 1),
    b"DEL": (1, 255),
    b"EXISTS": (1, 255),
    b"EXPIRE": (2, 2),
    b"PEXPIRE": (2, 2),
    b"TTL": (1, 1),
    b"PTTL": (1, 1),
    b"DBSIZE": (0, 0),
    b"BGREWRITEAOF": (0, 0),
    b"INFO": (0, 1),
}
WRITES = {b"FT.ADD", b"FT.DEL", b"SET", b"EXPIRE", b"PEXPIRE", b"DEL"}


def number(raw: bytes) -> int:
    if len(raw) > 20 or not raw.removeprefix(b"-").isdigit():
        raise CommandError("ERR expected integer")
    value = int(raw)
    if not -(1 << 63) <= value < 1 << 63:
        raise CommandError("ERR integer out of range")
    return value


def validate(cmd: bytes, args: Request) -> None:
    bounds = ARITIES.get(cmd)
    if bounds is None:
        raise CommandError("ERR unknown command")
    if not bounds[0] <= len(args) <= bounds[1]:
        raise CommandError(ARITY)
    if cmd in WRITES | {b"GET", b"EXISTS", b"TTL", b"PTTL"}:
        keys = args if cmd in {b"DEL", b"EXISTS"} else args[:1]
        if any(len(key) > 1024 for key in keys):
            raise CommandError("ERR key too long")


@dataclass(slots=True, eq=False)
class Session:
    closing: bool = False


class Database:
    def __init__(self, store: Store | None = None, journal: Journal | None = None) -> None:
        self.journal = journal
        self.store = store or Store()
        self.commands = 0

    def deadline(self, duration: bytes, unit: bytes) -> int:
        if unit not in (b"EX", b"PX"):
            raise CommandError(SYNTAX)
        delay = number(duration) * (1000 if unit == b"EX" else 1)
        result = self.store.clock() + delay
        if result >= 1 << 63:
            raise CommandError("ERR invalid expire time")
        return result

    def info(self) -> bytes:
        s = self.store
        metrics = {
            "total_commands_processed": self.commands,
            "used_memory": s.used,
            "maxmemory": s.budget,
            "evicted_keys": s.evicted,
            "expired_keys": s.expired,
            "keys": len(s.nodes),
            "documents": len(s.index.docs),
            "terms": len(s.index.postings),
            "aof_enabled": int(self.journal is not None),
            "aof_pending_bytes": self.journal.pending if self.journal else 0,
            "aof_rewrite_status": self.journal.rewrite_status if self.journal else "off",
            "aof_fsync": self.journal.policy if self.journal else "off",
            "aof_failed": int(bool(self.journal and self.journal.failed)),
        }
        return bulk("".join(f"{k}:{v}\r\n" for k, v in metrics.items()).encode())

    def execute(self, client: Session, request: Request) -> bytes:
        self.commands += 1
        cmd, args = request[0].upper(), request[1:]
        try:
            validate(cmd, args)
            return self.run(client, cmd, args)
        except (CommandError, SearchError) as exc:
            return error(str(exc))

    def search(self, args: Request) -> bytes:
        self.store.expire_due()
        options = args[1:]
        scores = bool(options and options[0].upper() == b"WITHSCORES")
        if scores:
            options = options[1:]
        offset, count = 0, 10
        if options:
            if len(options) != 3 or options[0].upper() != b"LIMIT":
                raise CommandError(SYNTAX)
            offset, count = number(options[1]), number(options[2])
        total, hits = self.store.index.search(args[0], offset, count)
        result = [integer(total)]
        for key, score in hits:
            result.append(bulk(key))
            if scores:
                result.append(bulk(format(score, ".15g").encode()))
        return array(result)

    def run(self, client: Session, cmd: bytes, args: Request) -> bytes:
        s = self.store
        match cmd:
            case b"PING" | b"ECHO":
                return bulk(args[0]) if args else PONG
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
                if self.journal.rewrite and not self.journal.rewrite.done():
                    raise CommandError("ERR rewrite in progress")
                s.expire_due()
                self.journal.compact(tuple(s.items()))
                return b"+Background append only file rewriting started\r\n"
            case b"INFO":
                return self.info()
            case b"DBSIZE":
                s.expire_due()
                return integer(len(s.nodes))
            case b"FT.SEARCH":
                return self.search(args)
            case b"FT.SUGGEST":
                s.expire_due()
                count = number(args[1]) if len(args) == 2 else 10
                return array(map(bulk, s.index.trie.suggest(args[0], count)))
            case b"FT.DEL":
                value = s.get(args[0])
                if value and not value.doc:
                    raise CommandError(WRONG_TYPE)
                return integer(int(s.delete(args[0])))
            case b"SET" | b"FT.ADD":
                if len(args) not in (2, 4):
                    raise CommandError(SYNTAX)
                until = self.deadline(args[3], args[2].upper()) if len(args) == 4 else 0
                if len(args) == 4 and number(args[3]) <= 0:
                    raise CommandError("ERR invalid expire time")
                s.put(args[0], Value(args[1], cmd == b"FT.ADD", until))
                return OK
            case b"GET":
                value = s.get(args[0], touch=True)
                if value and value.doc:
                    raise CommandError(WRONG_TYPE)
                return bulk(value.data if value else None)
            case b"DEL":
                return integer(sum(s.delete(key) for key in args))
            case b"EXISTS":
                return integer(sum(s.get(key) is not None for key in args))
            case b"EXPIRE" | b"PEXPIRE":
                until = self.deadline(args[1], b"EX" if cmd == b"EXPIRE" else b"PX")
                return integer(int(s.expire(args[0], until)))
            case b"TTL" | b"PTTL":
                value = s.get(args[0])
                if not value or not value.until:
                    return integer(-1 if value else -2)
                ms = max(0, value.until - s.clock())
                return integer(ms if cmd == b"PTTL" else (ms + 500) // 1000)
        return error(SYNTAX)
