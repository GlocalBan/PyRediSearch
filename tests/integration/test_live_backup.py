import asyncio
import hashlib
import json
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from redis.asyncio import Redis

from pyredisearch import backup
from pyredisearch.persistence.codec import MAGIC, encode
from pyredisearch.persistence.journal import Journal
from pyredisearch.server.commands import Database
from pyredisearch.server.replication import Feed
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store, Value


async def cli(*args: object, error: str = "") -> dict[str, object]:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "pyredisearch.backup",
        *map(str, args),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(proc.communicate(), 15)
    if error:
        assert proc.returncode and error in stderr.decode(), stderr
        assert not stdout
        return {}
    assert proc.returncode == 0, stderr
    result: dict[str, object] = json.loads(stdout)
    return result


async def test_live_backup_is_a_restorable_point_in_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "copy.aof"
    server = Server(Database(journal=Journal(tmp_path / "live", "always")))
    port = await server.start()
    entered, release = asyncio.Event(), asyncio.Event()
    original = Feed.drain

    async def paused(feed: Feed) -> None:
        if not entered.is_set():
            entered.set()
            await release.wait()
        await original(feed)

    monkeypatch.setattr(Feed, "drain", paused)
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            async with client.pipeline(transaction=False) as pipe:
                for i in range(130):
                    pipe.set(f"key{i}", b"\x00\xff")
                await pipe.execute()
            call: Callable[..., Awaitable[object]] = client.execute_command
            await call("FT.ADD", "entry", "điện toán")
            await client.set("expiring", "value", ex=300)
            async with asyncio.TaskGroup() as group:
                job = group.create_task(cli("create", path, "--port", port))
                try:
                    await asyncio.wait_for(entered.wait(), 5)
                    assert not path.exists()
                    await client.set("key0", "new")
                    await client.delete("entry")
                finally:
                    release.set()
            result = job.result()
            assert result["keys"] == 132 and result["documents"] == 1
            assert result["offset"] == 132
            assert result["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
            assert path.stat().st_mode & 0o077 == 0
            check = await cli("check", path, "--sha256", result["sha256"])
            assert check["keys"] == 132 and check["bytes"] == path.stat().st_size
            await cli("create", path, "--port", port, error="File exists")
            assert hashlib.sha256(path.read_bytes()).hexdigest() == result["sha256"]
            assert await client.get("key0") == b"new"
            assert not await client.exists("entry")
    finally:
        await server.close()
    restored = Server(Database(journal=Journal(path, "always")))
    port = await restored.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            assert await client.get("key0") == b"\x00\xff"
            query: Callable[..., Awaitable[object]] = client.execute_command
            assert await query("FT.SEARCH", "dien", "NOACCENTS") == [1, b"entry"]
            assert 0 < await client.ttl("expiring") <= 300
    finally:
        await restored.close()


async def test_check_is_read_only_even_on_damaged_or_truncated_files(tmp_path: Path) -> None:
    path = tmp_path / "image"
    frame = encode(((b"x", Value(b"value")),))
    expected = hashlib.sha256(MAGIC + frame).hexdigest()
    for raw, message in [
        (MAGIC + frame[:-1], "incomplete"),
        (MAGIC + frame[:-1] + b"!", "CRC"),
        (b"", "magic"),
        (MAGIC, "digest mismatch"),
    ]:
        path.write_bytes(raw)
        await cli("check", path, "--sha256", expected, error=message)
        assert path.read_bytes() == raw
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [path]


async def test_create_cleans_up_if_over_budget(tmp_path: Path) -> None:
    db = Database(Store())
    db.store.put(b"x", Value(b"v"), replay=True)
    server = Server(db)
    port = await server.start()
    try:
        await cli(
            "create", tmp_path / "tiny", "--port", port, "--maxmemory", 100, error="maxmemory"
        )
        assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))
    finally:
        await server.close()


async def test_snapshot_spans_multiple_write_buffers(tmp_path: Path) -> None:
    server = Server(Database())
    for n in range(4):
        server.db.store.put(bytes([n]), Value(bytes([n]) * (600 << 10)), replay=True)
    port = await server.start()
    try:
        path = tmp_path / "image"
        report = await cli("create", path, "--port", port)
        assert report["keys"] == 4 and path.stat().st_size > 2 << 20
        with path.open("rb") as stream:
            assert await asyncio.to_thread(backup.check, stream, 4 << 20, None) == {
                k: v for k, v in report.items() if k != "offset"
            }
    finally:
        await server.close()


async def test_restore_publishes_a_private_independent_journal(tmp_path: Path) -> None:
    source = tmp_path / "image"
    dest = tmp_path / "db"
    body = bytes(range(256)) * 4096
    raw = MAGIC + encode(
        (
            (b"binary", Value(body)),
            (b"doc", Value("dữ liệu".encode(), True)),
            (b"expired", Value(b"old", until=1)),
        )
    )
    source.write_bytes(raw)
    expected = hashlib.sha256(raw).hexdigest()
    result = await cli("restore", source, dest, "--sha256", expected.upper())
    assert result == await cli("check", dest, "--sha256", expected)
    assert result["keys"] == 2 and result["documents"] == 1
    assert not source.samefile(dest) and dest.stat().st_nlink == 1
    assert dest.stat().st_mode & 0o077 == 0
    assert dest.read_bytes() == raw
    server = Server(Database(journal=Journal(dest, "always")))
    port = await server.start()
    try:
        async with Redis(host="127.0.0.1", port=port, protocol=2) as client:
            assert await client.get("binary") == body
            call: Callable[..., Awaitable[object]] = client.execute_command
            assert await call("FT.SEARCH", "du lieu", "NOACCENTS") == [1, b"doc"]
            assert await client.get("expired") is None
            assert await client.set("new", "entry")
    finally:
        await server.close()
    assert source.read_bytes() == raw
    assert dest.stat().st_size > len(raw)


async def test_restore_refuses_existing_destination_and_invalid_images(tmp_path: Path) -> None:
    source = tmp_path / "image"
    dest = tmp_path / "db"
    raw = MAGIC + encode(((b"k", Value(b"value")),))
    source.write_bytes(raw)
    await cli("restore", source, source, error="File exists")
    dest.write_bytes(b"keep")
    await cli("restore", source, dest, error="File exists")
    assert dest.read_bytes() == b"keep"
    dest.unlink()
    await cli("restore", source, dest, "--sha256", "0" * 64, error="digest mismatch")
    await cli("restore", source, dest, "--maxmemory", 4, error="maxmemory")
    assert (
        await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]
        and source.read_bytes() == raw
    )
    for damaged, error in ((raw[:-1], "incomplete"), (raw[:-1] + b"!", "CRC")):
        source.write_bytes(damaged)
        await cli("restore", source, dest, error=error)
        assert (
            await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]
            and source.read_bytes() == damaged
        )
