import asyncio
import hashlib
import io
import os
import ssl
from pathlib import Path
from typing import BinaryIO

import pytest

from pyredisearch import backup
from pyredisearch.persistence.codec import MAGIC, encode
from pyredisearch.protocol.sync import END, OFFSET, manifest
from pyredisearch.storage.store import Value

IMAGE = MAGIC + encode(((b"key", Value(b"v")),))
DIGEST = hashlib.sha256(IMAGE).hexdigest()
HISTORY = bytes(range(16))


async def write_image(
    stream: BinaryIO, port: int, budget: int, token: bytes | None, *, tls: ssl.SSLContext | None
) -> tuple[int, str]:
    stream.write(IMAGE)
    return 9, DIGEST


def test_concurrent_destination_is_never_replaced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "copy.aof"
    monkeypatch.setattr(backup, "download", write_image)
    link = os.link

    def race(temp: str, dest: Path) -> None:
        dest.write_bytes(b"keep")
        link(temp, dest)

    monkeypatch.setattr(os, "link", race)
    with pytest.raises(FileExistsError):
        backup.create(path, 6379, 1024)
    assert path.read_bytes() == b"keep"
    assert list(tmp_path.iterdir()) == [path]


def test_refuse_incomplete_writes_even_on_a_frame_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(backup, "download", write_image)

    def truncate(stream: BinaryIO) -> None:
        stream.truncate(len(MAGIC))

    monkeypatch.setattr(backup, "sync", truncate)
    with pytest.raises(ValueError, match="digest mismatch"):
        backup.create(tmp_path / "copy", 6379, 1024)
    assert not list(tmp_path.iterdir())


def test_create_and_check_report_the_same_digest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "copy"
    monkeypatch.setattr(backup, "download", write_image)
    report = backup.create(path, 6379, 1024)
    assert report.pop("offset") == 9
    with path.open("rb") as stream:
        assert backup.check(stream, 1024, DIGEST.upper()) == report
    assert path.read_bytes() == IMAGE
    with pytest.raises(FileExistsError):
        backup.create(path, 6379, 1024)


@pytest.mark.parametrize(
    "raw",
    [
        manifest(True, HISTORY, 0, 0),
        manifest(False, HISTORY, 2, 2)
        + OFFSET.pack(1)
        + IMAGE[len(MAGIC) :]
        + OFFSET.pack(2)
        + IMAGE[len(MAGIC) :]
        + OFFSET.pack(2)
        + END,
        manifest(False, HISTORY, 1, 1) + OFFSET.pack(1) + END,
        manifest(False, HISTORY, 1, 1) + OFFSET.pack(1) + encode(((b"k", None),)),
        manifest(False, HISTORY, 1, 1) + OFFSET.pack(2) + IMAGE[len(MAGIC) :],
        manifest(False, HISTORY, 1, 0) + OFFSET.pack(2) + END,
    ],
)
async def test_invalid_live_snapshot_is_rejected(raw: bytes) -> None:
    async def send(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.read(128)
        writer.write(raw)
        await writer.drain()
        writer.close()

    async with await asyncio.start_server(send, "127.0.0.1", 0) as server:
        port = int(server.sockets[0].getsockname()[1])
        with pytest.raises(ValueError, match="snapshot"):
            await backup.download(io.BytesIO(), port, 1024)
