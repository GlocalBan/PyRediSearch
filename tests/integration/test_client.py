import asyncio

import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store


async def test_real_client() -> None:
    server = Server(Database(Store(260)))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            async with client.pipeline(transaction=False) as pipe:
                pipe.set("a", "1")
                pipe.set("b", "2")
                pipe.get("a")
                pipe.set("c", "3")
                pipe.get("b")
                assert await pipe.execute() == [True, True, b"1", True, None]
            assert await client.ttl("b") == -2
            assert await client.ttl("a") == -1
            assert await client.expire("a", 10)
            assert await client.ttl("a") == 10
            assert await client.set("a", "z", px=15)
            await asyncio.sleep(0.12)
            assert b"a" not in server.db.store.nodes
            assert await client.get("a") is None
            with pytest.raises(ResponseError):
                await client.set("c", "t" * 400)
            assert await client.get("c") == b"3"
            assert await client.delete("c", "c") == 1
            assert await client.set(b"\x00", b"\r\n\xff")
            assert await client.get(b"\x00") == b"\r\n\xff"
    finally:
        await server.close()
