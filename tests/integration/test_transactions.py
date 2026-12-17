import asyncio
from collections.abc import Callable
from pathlib import Path

import pytest
from redis.asyncio import Redis
from redis.exceptions import WatchError

from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import NULL_ARRAY, OK
from pyredisearch.server.commands import Database
from pyredisearch.server.sessions import Session
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store


@pytest.mark.chaos
async def test_concurrent_debit(tmp_path: Path) -> None:
    path = tmp_path / "balances"
    server = Server(Database(journal=Journal(path, "always")))
    port = await server.start()
    conflicts = 0
    meet = asyncio.Barrier(20)

    async def debit() -> None:
        nonlocal conflicts
        async with Redis(host="127.0.0.1", port=port, protocol=2) as conn:
            first = True
            for _ in range(5):
                async with conn.pipeline() as p:
                    while True:
                        try:
                            await p.watch("balance")
                            current = await p.get("balance")
                            if first:
                                first = False
                                await meet.wait()
                            begin: Callable[[], None] = p.multi
                            begin()
                            p.set("balance", int(current) - 1)
                            await p.execute()
                            break
                        except WatchError:
                            conflicts += 1

    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as r:
            await r.set("balance", 100)
            async with asyncio.timeout(20):
                await asyncio.gather(*(debit() for _ in range(20)))
            assert await r.get("balance") == b"0"
            assert conflicts >= 19
    finally:
        await server.close()
    assert not server.db.sessions.watches
    store = Store()
    journal = Journal(path, "always")
    await journal.start(store)
    try:
        value = store.get(b"balance")
        assert value and value.data == b"0"
    finally:
        await journal.close()


def test_dirty_watch_aba_ttl_and_runtime_errors() -> None:
    now = 500
    db = Database(Store(2500, lambda: now))
    a, b = Session(), Session()

    def cmd(c: Session, *parts: bytes) -> bytes:
        return db.execute(c, parts)

    cmd(a, b"WATCH", b"k")
    cmd(b, b"SET", b"k", b"a")
    cmd(b, b"DEL", b"k")
    cmd(a, b"MULTI")
    assert cmd(a, b"EXEC") == NULL_ARRAY
    cmd(b, b"SET", b"k", b"a", b"PX", b"1")
    cmd(a, b"WATCH", b"k")
    now += 1
    cmd(a, b"MULTI")
    cmd(a, b"SET", b"k", b"1")
    assert cmd(a, b"EXEC") == NULL_ARRAY
    cmd(a, b"MULTI")
    cmd(a, b"SET", b"k", b"1")
    assert cmd(a, b"bad").startswith(b"-ERR")
    assert cmd(a, b"EXEC").startswith(b"-EXECABORT")
    assert not db.store.get(b"k")
    cmd(a, b"MULTI")
    cmd(a, b"SET", b"k", b"1")
    cmd(a, b"FT.DEL", b"k")
    reply = cmd(a, b"EXEC")
    assert reply.startswith(b"*2\r\n+OK\r\n-WRONGTYPE")
    assert db.store.get(b"k")
    cmd(a, b"MULTI")
    assert cmd(a, b"DISCARD") == OK
    assert not db.sessions.watches


async def test_subscription() -> None:
    server = Server(Database())
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client, client.pubsub() as sub:
            await sub.subscribe("demo")
            ack = await sub.get_message(timeout=2)
            assert ack and ack["type"] == "subscribe"
            assert await client.publish("demo", b"binary\r\n") == 1
            message = await sub.get_message(timeout=2)
            assert message and message["data"] == b"binary\r\n"
            await sub.unsubscribe()
            ack = await sub.get_message(timeout=2)
            assert ack and ack["type"] == "unsubscribe"
            assert await client.publish("demo", b"x") == 0
    finally:
        await server.close()
    assert not server.db.sessions.subscribers
