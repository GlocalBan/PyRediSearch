"""Failure injection at the real TCP acknowledgment boundary."""

import asyncio
import threading
from collections.abc import Iterable
from pathlib import Path

import pytest

from pyredisearch.persistence import journal as journal_module
from pyredisearch.persistence.codec import HEADER, MAGIC, decode, unpack_header
from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import OK, PONG, encode
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server


async def test_fsync_does_not_block_ping_or_leak_early_ack(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    journal = Journal(tmp_path / "log", "always")
    server = Server(Database(journal=journal))
    port = await server.start()
    original = journal.disk.append
    started, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()

    def pause(frames: Iterable[bytes], durable: bool) -> None:
        assert durable
        loop.call_soon_threadsafe(started.set)
        if not release.wait(5):
            raise OSError("release not signalled")
        original(frames, durable)

    monkeypatch.setattr(journal.disk, "append", pause)
    try:
        async with asyncio.timeout(4):
            r1, w1 = await asyncio.open_connection("127.0.0.1", port)
            r2, w2 = await asyncio.open_connection("127.0.0.1", port)
            w1.write(encode((b"SET", b"x", b"v")))
            await started.wait()
            ack = asyncio.create_task(r1.readline())
            w2.write(encode((b"PING",)))
            assert await r2.readline() == PONG
            w2.write(encode((b"GET", b"x")))
            read = asyncio.create_task(r2.readexactly(7))
            await asyncio.sleep(0.02)
            assert not ack.done() and not read.done()
            release.set()
            assert await ack == OK
            assert await read == b"$1\r\nv\r\n"
            for w in (w1, w2):
                w.close()
                await w.wait_closed()
    finally:
        release.set()
        await server.close()


async def test_queue_pressure_preserves_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(journal_module, "MAX_PENDING", 1)
    log = Journal(tmp_path / "log", "no")
    server = Server(Database(journal=log))
    port = await server.start()
    try:
        async with asyncio.timeout(4):
            r, w = await asyncio.open_connection("127.0.0.1", port)
            w.write(
                b"".join(encode((b"SET", b"x", str(n).encode())) for n in range(80))
                + encode((b"GET", b"x"))
            )
            assert await r.readexactly(408) == OK * 80 + b"$2\r\n79\r\n"
            assert log.syncs == 0
            w.close()
            await w.wait_closed()
    finally:
        await server.close()


async def test_transaction_in_one_frame(tmp_path: Path) -> None:
    path = tmp_path / "tx"
    server = Server(Database(journal=Journal(path, "always")))
    port = await server.start()
    try:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(
            b"".join(
                encode(req)
                for req in (
                    (b"MULTI",),
                    (b"SET", b"x", b"1"),
                    (b"FT.ADD", b"y", b"cat"),
                    (b"EXEC",),
                    (b"QUIT",),
                )
            )
        )
        async with asyncio.timeout(2):
            assert await r.read() == OK + b"+QUEUED\r\n" * 2 + b"*2\r\n" + OK * 3
        w.close()
        await w.wait_closed()
    finally:
        await server.close()
    raw = await asyncio.to_thread(path.read_bytes)
    end = len(MAGIC) + HEADER.size
    size, crc = unpack_header(raw[len(MAGIC) : end])
    assert len(raw) == end + size
    assert [key for key, _ in decode(raw[end:], crc)] == [b"x", b"y"]
