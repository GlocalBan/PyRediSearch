import asyncio

import pytest

from pyredisearch.protocol.resp import encode
from pyredisearch.server import tcp
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server


async def test_order_and_protocol_error() -> None:
    server = Server(Database())
    port = await server.start()
    try:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(encode((b"ping",)) * 70 + encode((b"ECHO", b"a\r\nb")) + b"?")
        async with asyncio.timeout(3):
            assert await r.read() == b"+PONG\r\n" * 70 + b"$4\r\na\r\nb\r\n-ERR Protocol error\r\n"
        w.close()
        await w.wait_closed()
    finally:
        await server.close()


async def test_busy_pipeline_yields_only_between_commands(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[bytes] = []
    loop = asyncio.get_running_loop()
    now = 0.0

    def changed(key: bytes) -> None:
        nonlocal now
        events.append(key)
        if key == b"a":
            now += 0.010
            loop.call_soon(events.append, b"other")

    monkeypatch.setattr(tcp, "monotonic", lambda: now)
    server = Server(Database())
    server.db.store.invalidate = changed
    port = await server.start()
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(
            encode((b"MULTI",))
            + encode((b"SET", b"a", b"1"))
            + encode((b"SET", b"b", b"2"))
            + encode((b"EXEC",))
            + encode((b"SET", b"c", b"3"))
            + encode((b"QUIT",))
        )
        async with asyncio.timeout(3):
            assert (
                await reader.read() == b"+OK\r\n" + b"+QUEUED\r\n" * 2 + b"*2\r\n" + b"+OK\r\n" * 4
            )
        writer.close()
        await writer.wait_closed()
        assert events == [b"a", b"b", b"other", b"c"]
    finally:
        await server.close()


@pytest.mark.parametrize("subscribed", [False, True])
async def test_partial_frame_timeout_closes_and_cleans_session(
    monkeypatch: pytest.MonkeyPatch, subscribed: bool
) -> None:
    monkeypatch.setattr(tcp, "FRAME_TIMEOUT", 0.05)
    server = Server(Database())
    port = await server.start()
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        wire = encode((b"WATCH", b"k"))
        reply = b"+OK\r\n"
        if subscribed:
            wire += encode((b"SUBSCRIBE", b"news"))
            reply += b"*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n"
        else:
            wire += encode((b"MULTI",)) + encode((b"SET", b"k", b"staged"))
            reply += b"+OK\r\n+QUEUED\r\n"
        writer.write(wire + b"*1\r\n")
        async with asyncio.timeout(1):
            assert await reader.read() == reply + b"-ERR request timeout\r\n"
        assert server.db.metrics.request_timeouts == 1
        assert not server.db.store.nodes
        assert not server.db.sessions.watches
        assert not server.db.sessions.subscribers
    finally:
        writer.close()
        await writer.wait_closed()
        await server.close()


async def test_fragment_deadline_does_not_slide_or_leak_to_next_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deadlines: asyncio.Queue[float] = asyncio.Queue()
    timeout_at = asyncio.timeout_at

    def observe(when: float | None) -> asyncio.Timeout:
        if when is not None:
            deadlines.put_nowait(when)
        return timeout_at(when)

    monkeypatch.setattr(asyncio, "timeout_at", observe)
    server = Server(Database())
    port = await server.start()
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        async with asyncio.timeout(1):
            writer.write(b"*1\r\n")
            first = await deadlines.get()
            writer.write(b"$4\r\nP")
            assert await deadlines.get() == first
            writer.write(b"ING\r\n*1\r\n")
            assert await reader.readline() == b"+PONG\r\n"
            assert await deadlines.get() > first
            writer.write(b"$4\r\nPING\r\n\r\n")
            assert await reader.readline() == b"+PONG\r\n"
            assert deadlines.empty()
            writer.write(encode((b"QUIT",)))
            assert await reader.read() == b"+OK\r\n"
    finally:
        writer.close()
        await writer.wait_closed()
        await server.close()


async def test_large_transaction_streams_original_values_in_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pyredisearch.protocol.resp import NIL, OK, array, bulk
    from pyredisearch.storage.store import Value

    server = Server(Database())
    body = bytes(range(256)) * 1024
    server.db.store.put(b"k", Value(body), replay=True)
    port = await server.start()
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writes: list[int] = []
    original = asyncio.StreamWriter.write

    def observe(stream: asyncio.StreamWriter, chunk: bytes | bytearray | memoryview) -> None:
        if stream is not writer:
            writes.append(len(chunk))
        original(stream, chunk)

    monkeypatch.setattr(asyncio.StreamWriter, "write", observe)
    try:
        requests = [
            (b"MGET", b"k", b"absent", b"k"),
            (b"GET", b"k"),
            (b"GETEX", b"k", b"EX", b"60"),
            (b"SET", b"k", b"after", b"GET"),
            (b"GETDEL", b"k"),
            (b"GET", b"k"),
            (b"FT.DEL", b"bad"),
        ]
        server.db.store.put(b"bad", Value(b"string"), replay=True)
        writer.write(
            encode((b"PING",))
            + encode((b"MULTI",))
            + b"".join(map(encode, requests))
            + encode((b"EXEC",))
            + encode((b"PING",))
            + encode((b"QUIT",))
        )
        big = bulk(body)
        reply = array(
            [
                array([big, NIL, big]),
                big,
                big,
                big,
                bulk(b"after"),
                NIL,
                b"-WRONGTYPE operation against a key holding the wrong kind of value\r\n",
            ]
        )
        async with asyncio.timeout(4):
            assert await reader.read() == (
                b"+PONG\r\n" + OK + b"+QUEUED\r\n" * len(requests) + reply + b"+PONG\r\n" + OK
            )
        assert max(writes) <= 65536
        assert server.db.store.get(b"k") is None
    finally:
        writer.close()
        await writer.wait_closed()
        await server.close()


async def test_pipeline_rejects_malformed_prefix_without_waiting_for_eof() -> None:
    server = Server(Database())
    port = await server.start()
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(encode((b"PING",)) + b"*1\r\n$2\r\nOK!")
        assert await asyncio.wait_for(reader.read(), 2) == b"+PONG\r\n-ERR Protocol error\r\n"
        assert not server.db.metrics.request_timeouts
    finally:
        writer.close()
        await writer.wait_closed()
        await server.close()
