"""Failure injection at the real TCP acknowledgment boundary."""

import asyncio
import socket
import threading
from collections.abc import Awaitable, Callable, Iterable
from pathlib import Path

import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from pyredisearch.persistence import journal as journal_module
from pyredisearch.persistence.codec import HEADER, MAGIC, decode, unpack_header
from pyredisearch.persistence.codec import encode as record
from pyredisearch.persistence.disk import Disk, Snapshot, write_snapshot
from pyredisearch.persistence.journal import Journal
from pyredisearch.protocol.resp import OK, PONG, encode
from pyredisearch.protocol.sync import END, HELLO, OFFSET, read_manifest, read_record
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Effects, Store, Value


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
            assert journal.pending > 0
            assert b"aof_queued_frames:0\r\n" in server.db.info()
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


@pytest.mark.chaos
@pytest.mark.parametrize("failure", ["write", "partial", "sync"])
async def test_live_journal_failure_during_rewrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    path = tmp_path / "log"
    log = Journal(path, "always")
    server = Server(Database(journal=log))
    port = await server.start()
    original = path.stat().st_ino
    loop = asyncio.get_running_loop()
    snapshot_ready, writing = asyncio.Event(), asyncio.Event()
    install, fail = threading.Event(), threading.Event()
    append, submit = log.disk.append, log.submit

    def snapshot(file: Path, data: Snapshot) -> None:
        write_snapshot(file, data)
        loop.call_soon_threadsafe(snapshot_ready.set)
        assert install.wait(8)

    def fault(frames: Iterable[bytes], durable: bool) -> None:
        assert durable
        if failure == "partial":
            (frame,) = frames
            append([frame[:-1]], False)
        elif failure == "sync":
            append(frames, False)  # Visible after flush, durability still unknown.
        loop.call_soon_threadsafe(writing.set)
        assert fail.wait(5)
        raise OSError("injected live journal failure")

    def queue_behind_transaction(effects: Effects) -> bytes:
        frame = submit(effects)
        fail.set()
        return frame

    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    replica, upstream = await asyncio.open_connection("127.0.0.1", port)
    try:
        async with (
            asyncio.timeout(7),
            Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=3) as client,
        ):
            assert await client.set("keep", "ok")
            upstream.write(encode((b"PY.SYNC",)))
            initial = HELLO + record(((b"keep", Value(b"ok")),)) + END
            assert await replica.readexactly(len(initial)) == initial
            monkeypatch.setattr(journal_module, "write_snapshot", snapshot)
            writer.write(encode((b"BGREWRITEAOF",)))
            assert (await reader.readline()).startswith(b"+Background")
            await snapshot_ready.wait()
            monkeypatch.setattr(log.disk, "append", fault)

            async def transaction() -> None:
                async with client.pipeline() as pipe:
                    pipe.set("x", "one")
                    pipe.set("y", "two")
                    with pytest.raises(ResponseError, match="MISCONF"):
                        await pipe.execute()

            async with asyncio.TaskGroup() as group:
                group.create_task(transaction())
                await writing.wait()
                monkeypatch.setattr(log, "submit", queue_behind_transaction)
                writer.write(encode((b"GET", b"x")) + encode((b"SET", b"later", b"3")))
                for _ in range(2):
                    assert (await reader.readline()).startswith(b"-MISCONF ")
            install.set()
            assert log.rewrite
            await log.rewrite
            assert log.failed and log.rewrite_status == "failed"
            assert log.pending == 0 and path.stat().st_ino == original
            assert not (await replica.read()).strip(b"\x00")  # Heartbeats only.
            writer.write(encode((b"PING",)))
            assert await reader.readline() == PONG
            assert (await client.info())["aof_failed"] == 1
            with pytest.raises(ResponseError, match="MISCONF"):
                await client.get("x")
    finally:
        fail.set()
        install.set()
        writer.close()
        upstream.close()
        await server.close()

    recovered = Store()
    disk = Disk(path)
    disk.open(recovered)
    disk.close()
    expected = {b"keep": Value(b"ok")}
    if failure == "sync":
        expected.update({b"x": Value(b"one"), b"y": Value(b"two")})
    else:
        assert path.read_bytes() == MAGIC + record(((b"keep", Value(b"ok")),))
    assert dict(recovered.items()) == expected


async def test_failed_journal_clears_watch_and_preserves_pipeline(tmp_path: Path) -> None:
    log = Journal(tmp_path / "log", "always")
    server = Server(Database(journal=log))
    port = await server.start()
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        async with asyncio.timeout(3):
            writer.write(encode((b"WATCH", b"k")) + encode((b"MULTI",)))
            assert await reader.readexactly(2 * len(OK)) == OK * 2
            assert server.db.sessions.watches
            log.failed = True
            writer.write(encode((b"PING",)))
            assert await reader.readline() == PONG
            assert not server.db.sessions.watches
            writer.write(
                encode((b"SET", b"k", b"v")) * 64
                + encode((b"EXEC",))
                + encode((b"ECHO", b"ok"))
                + b"?"
            )
            assert await reader.read() == (
                b"-MISCONF journal failed, restart required\r\n" * 65
                + b"$2\r\nok\r\n-ERR Protocol error\r\n"
            )
            assert not server.db.store.get(b"k")
    finally:
        writer.close()
        await server.close()


async def test_info_reports_queued_frames(tmp_path: Path) -> None:
    journal = Journal(tmp_path / "log", "always")
    server = Server(Database(journal=journal))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            assert (await client.info())["aof_queued_frames"] == 0
            journal.submit(((b"x", Value(b"v")),))
            assert b"aof_queued_frames:1\r\n" in server.db.info()
            assert await journal.barrier()
            info = await client.info()
            assert info["aof_queued_frames"] == info["aof_pending_bytes"] == 0
    finally:
        await server.close()


@pytest.mark.parametrize("fail", [False, True])
async def test_reconnect_fences_unacknowledged_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fail: bool
) -> None:
    journal = Journal(tmp_path / "log", "always")
    server = Server(Database(journal=journal))
    port = await server.start()
    entered, release = asyncio.Event(), threading.Event()
    append = journal.disk.append
    loop = asyncio.get_running_loop()

    def blocked(frames: Iterable[bytes], durable: bool) -> None:
        loop.call_soon_threadsafe(entered.set)
        if not release.wait(5) or fail:
            raise OSError("injected sync failure")
        append(frames, durable)

    writers = []
    try:
        async with asyncio.timeout(6):
            r, w = await asyncio.open_connection("127.0.0.1", port)
            writers.append(w)
            w.write(encode((b"PY.SYNC", b"", OFFSET.pack(0))))
            mode, history, target, count = await read_manifest(r)
            assert (mode, target, count) == (False, 0, 0)
            assert await read_record(r) == (0, None)
            w.close()
            await w.wait_closed()

            monkeypatch.setattr(journal.disk, "append", blocked)
            client, writer = await asyncio.open_connection("127.0.0.1", port)
            writers.append(writer)
            writer.write(encode((b"SET", b"k", b"tentative")))
            await entered.wait()
            reached = asyncio.Event()
            barrier = journal.barrier

            async def waiting() -> bool:
                reached.set()
                return await barrier()

            monkeypatch.setattr(journal, "barrier", waiting)
            replica, req = await asyncio.open_connection("127.0.0.1", port)
            writers.append(req)
            req.write(encode((b"PY.SYNC", history, OFFSET.pack(0))))
            response = asyncio.create_task(read_manifest(replica))
            await reached.wait()
            assert not response.done()
            release.set()
            if fail:
                assert (await client.readline()).startswith(b"-MISCONF")
                with pytest.raises(asyncio.IncompleteReadError) as exc:
                    await response
                assert not exc.value.partial
            else:
                assert await client.readline() == OK
                assert await response == (True, history, 1, 1)
                assert await read_record(replica) == (1, ((b"k", Value(b"tentative")),))
                assert await read_record(replica) == (1, None)
    finally:
        release.set()
        for writer in writers:
            writer.close()
        await server.close()


async def test_idle_sweep_exempts_complete_commands_waiting_for_disk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    journal = Journal(tmp_path / "log", "always")
    server = Server(Database(journal=journal))
    port = await server.start()
    waiting, release = asyncio.Event(), asyncio.Event()
    barrier = journal.barrier

    async def pause() -> bool:
        waiting.set()
        await release.wait()
        return await barrier()

    monkeypatch.setattr(journal, "barrier", pause)
    active, writer = await asyncio.open_connection("127.0.0.1", port)
    idle, other = await asyncio.open_connection("127.0.0.1", port)
    try:
        async with asyncio.timeout(3):
            writer.write(encode((b"SET", b"x", b"v")))
            await waiting.wait()
            other.write(encode((b"PING",)))
            assert await idle.readline() == PONG
            loop = asyncio.get_running_loop()
            server.close_idle(loop.time() + 121)
            assert await idle.read() == b""
            release.set()
            assert await active.readline() == OK
            writer.write(encode((b"PING",)))
            assert await active.readline() == PONG
            server.close_idle(loop.time() + 121)
            assert await active.read() == b""
    finally:
        release.set()
        writer.close()
        other.close()
        await server.close()


async def test_server_compacts_growing_log_and_recovers_concurrent_delta(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "history"
    loop = asyncio.get_running_loop()
    started, release = asyncio.Event(), threading.Event()

    def slow(file: Path, snapshot: Snapshot) -> None:
        loop.call_soon_threadsafe(started.set)
        assert release.wait(8)
        write_snapshot(file, snapshot)

    monkeypatch.setattr(journal_module, "write_snapshot", slow)
    log = Journal(path, "everysec", auto_rewrite_min_bytes=1024)
    server = Server(Database(journal=log))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            call: Callable[..., Awaitable[object]] = client.execute_command
            for i in range(12):
                await client.set("k", bytes([i]) * 100)
            await asyncio.wait_for(started.wait(), 5)
            before = await client.info()
            assert before["aof_rewrite_status"] == "running"
            assert before["aof_auto_rewrite_min_bytes"] == 1024
            assert before["aof_current_size"] == path.stat().st_size
            assert before["aof_base_size"] == len(MAGIC)
            with pytest.raises(ResponseError, match="rewrite in progress"):
                await call("BGREWRITEAOF")
            await call("FT.ADD", "d", "dữ liệu")
            release.set()
            assert log.rewrite
            await asyncio.wait_for(log.rewrite, 5)
            after = await client.info()
            assert after["aof_rewrites"] == 1 and not after["aof_rewrite_failures"]
            assert after["aof_rewrite_status"] == "ok"
            assert after["aof_current_size"] == after["aof_base_size"] == path.stat().st_size
            assert after["aof_current_size"] < before["aof_current_size"]
    finally:
        release.set()
        await server.close()
    recovered, disk = Store(), Disk(path)
    disk.open(recovered)
    disk.close()
    assert recovered.get(b"k") == Value(bytes([11]) * 100)
    assert recovered.index.search(b"du lieu", noaccents=True)[0] == 1


@pytest.mark.parametrize("fail", [False, True])
async def test_publish_waits_for_prior_write_and_skips_failed_batches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fail: bool
) -> None:
    log = Journal(tmp_path / "log", "always")
    server = Server(Database(journal=log))
    port = await server.start()
    original = log.disk.append
    started, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()

    def pause(frames: Iterable[bytes], durable: bool) -> None:
        loop.call_soon_threadsafe(started.set)
        if not release.wait(5) or fail:
            raise OSError("simulated write failure")
        original(frames, durable)

    monkeypatch.setattr(log.disk, "append", pause)
    try:
        async with asyncio.timeout(4):
            sub, listener = await asyncio.open_connection("127.0.0.1", port)
            pub, sender = await asyncio.open_connection("127.0.0.1", port)
            listener.write(encode((b"SUBSCRIBE", b"events")))
            ack = b"*3\r\n$9\r\nsubscribe\r\n$6\r\nevents\r\n:1\r\n"
            assert await sub.readexactly(len(ack)) == ack
            sender.write(encode((b"SET", b"k", b"v")) + encode((b"PUBLISH", b"events", b"updated")))
            await started.wait()
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(sub.read(1), 0.03)
            release.set()
            if fail:
                assert (await pub.readline()).startswith(b"-MISCONF")
                assert (await pub.readline()).startswith(b"-MISCONF")
                listener.write(encode((b"PING",)))
                assert await sub.readline() == PONG
            else:
                assert await pub.readline() == OK
                assert await pub.readline() == b":1\r\n"
                event = encode((b"message", b"events", b"updated"))
                assert await sub.readexactly(len(event)) == event
    finally:
        release.set()
        listener.close()
        sender.close()
        await server.close()


async def test_subscription_becomes_visible_only_when_ack_can_be_sent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = Journal(tmp_path / "log", "always")
    server = Server(Database(journal=log))
    port = await server.start()
    waiting, release = asyncio.Event(), asyncio.Event()
    original = log.barrier

    async def hold() -> bool:
        waiting.set()
        await release.wait()
        return await original()

    monkeypatch.setattr(log, "barrier", hold)
    try:
        async with asyncio.timeout(4):
            sub, listener = await asyncio.open_connection("127.0.0.1", port)
            listener.write(encode((b"SET", b"ready", b"1")) + encode((b"SUBSCRIBE", b"events")))
            await waiting.wait()
            assert not server.db.sessions.subscribers
            release.set()
            ack = OK + b"*3\r\n$9\r\nsubscribe\r\n$6\r\nevents\r\n:1\r\n"
            assert await sub.readexactly(len(ack)) == ack
            assert set(server.db.sessions.subscribers) == {b"events"}
            listener.write(encode((b"UNSUBSCRIBE",)) + encode((b"PING",)))
            end = b"*3\r\n$11\r\nunsubscribe\r\n$6\r\nevents\r\n:0\r\n" + PONG
            assert await sub.readexactly(len(end)) == end
            assert not server.db.sessions.subscribers
    finally:
        release.set()
        listener.close()
        await server.close()


@pytest.mark.parametrize("transaction", [False, True])
async def test_failed_write_discards_all_large_reply_segments(
    transaction: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = Journal(tmp_path / "log", "always")
    server = Server(Database(journal=log))
    port = await server.start()
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        async with asyncio.timeout(4):
            writer.write(encode((b"SET", b"k", b"before" * 100000)))
            assert await reader.readline() == OK

            def fail(frames: Iterable[bytes], durable: bool) -> None:
                raise OSError("simulated journal failure")

            monkeypatch.setattr(log.disk, "append", fail)
            if transaction:
                writer.write(encode((b"MULTI",)) + encode((b"GETDEL", b"k")))
                assert await reader.readline() == OK
                assert await reader.readline() == b"+QUEUED\r\n"
            writer.write(
                encode((b"EXEC",) if transaction else (b"GETDEL", b"k"))
                + encode((b"PING",))
                + encode((b"QUIT",))
            )
            assert (
                await reader.read() == b"-MISCONF journal failed, restart required\r\n" + PONG + OK
            )
    finally:
        writer.close()
        await writer.wait_closed()
        await server.close()


@pytest.mark.parametrize("fault", ["truncate", "replace", "unlink", "extend", "short"])
async def test_changed_journal_cannot_ack_a_new_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    path = tmp_path / "live"
    log = Journal(path, "always")
    server = Server(Database(journal=log))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=3) as client:
            assert await client.set("first", "safe")
            original = path.read_bytes()
            if fault == "truncate":
                path.write_bytes(MAGIC)
            elif fault == "replace":
                path.rename(tmp_path / "old")
                path.write_bytes(original)
            elif fault == "unlink":
                path.unlink()
            elif fault == "extend":
                with path.open("ab") as stream:
                    stream.write(b"unexpected")
            else:
                append = log.disk.append

                def short(frames: Iterable[bytes], durable: bool) -> None:
                    append([b"".join(frames)[:-1]], durable)

                monkeypatch.setattr(log.disk, "append", short)
            before = path.read_bytes() if path.exists() else None
            with pytest.raises(ResponseError, match="MISCONF"):
                await client.set("second", "lost")
            assert log.failed
            if fault != "short":
                assert (path.read_bytes() if path.exists() else None) == before
            with pytest.raises(ResponseError, match="MISCONF"):
                await client.get("second")
            ping: Callable[..., Awaitable[bool]] = client.execute_command
            assert await ping("PING")
    finally:
        await server.close()


@pytest.mark.parametrize("peer_eof", [False, True])
async def test_blocked_subscriber_cannot_hold_journal_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, peer_eof: bool
) -> None:
    from pyredisearch.server import tcp

    monkeypatch.setattr(tcp, "CLOSE_TIMEOUT", 0.05)
    path = tmp_path / "db"
    log = Journal(path, "everysec")
    server = Server(Database(journal=log))
    port = await server.start()
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    sock.setblocking(False)
    await asyncio.get_running_loop().sock_connect(sock, ("127.0.0.1", port))
    reader, writer = await asyncio.open_connection(sock=sock, limit=1024)
    try:
        writer.write(encode((b"SET", b"k", b"ack")) + encode((b"SUBSCRIBE", b"a")))
        assert await reader.readline() == OK
        await reader.readuntil(b":1\r\n")
        peer = next(iter(server.clients.values()))
        peer.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        server.db.sessions.publish(b"a", b"x" * (1 << 20))
        assert peer.transport.get_write_buffer_size() > 0
        if peer_eof:
            handler = next(iter(server.clients))
            writer.write_eof()
            await asyncio.wait_for(handler, 2)
            assert peer.transport.get_write_buffer_size() == 0
        await asyncio.wait_for(server.close(), 2)
        assert not server.clients and log.disk.lock.closed
        recovered, disk = Store(), Disk(path)
        disk.open(recovered)
        disk.close()
        assert recovered.get(b"k") == Value(b"ack")
    finally:
        writer.transport.abort()
        await server.close()
