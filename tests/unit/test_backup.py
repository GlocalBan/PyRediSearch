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
from pyredisearch.persistence.disk import sync_directory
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


def test_check_hashes_exactly_the_replayed_bytes_in_one_pass() -> None:
    class Counted(io.BytesIO):
        read_bytes = 0

        def read(self, size: int | None = -1) -> bytes:
            data = super().read(size)
            self.read_bytes += len(data)
            return data

    stream = Counted(IMAGE)
    assert backup.check(stream, 1024, DIGEST)["keys"] == 1
    assert stream.read_bytes == len(IMAGE)


@pytest.mark.parametrize("append", [True, False])
def test_check_detects_a_file_changing_during_replay(tmp_path: Path, append: bool) -> None:
    path = tmp_path / "image"
    path.write_bytes(IMAGE)

    class Changing(io.BufferedReader):
        def read(self, size: int | None = -1) -> bytes:
            chunk = super().read(size)
            if not chunk:
                if append:
                    with path.open("ab") as other:
                        other.write(encode(((b"later", Value(b"more")),)))
                else:
                    path.write_bytes(MAGIC + encode(((b"key", Value(b"x")),)))
                    os.utime(path, (1, 1))
            return chunk

    with Changing(io.FileIO(path, "r")) as stream:
        with pytest.raises(ValueError, match="changed"):
            backup.check(stream, 1024, None)


def test_restore_keeps_a_concurrently_created_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, path = tmp_path / "source", tmp_path / "copy"
    source.write_bytes(IMAGE)
    original = os.link

    def race(temp: str, dest: Path) -> None:
        dest.write_bytes(b"keep")
        original(temp, dest)

    monkeypatch.setattr(os, "link", race)
    with pytest.raises(FileExistsError):
        backup.restore(source, path, 1024)
    assert path.read_bytes() == b"keep" and source.read_bytes() == IMAGE
    assert set(tmp_path.iterdir()) == {path, source}


def test_restore_checks_destination_even_without_external_digest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, path = tmp_path / "source", tmp_path / "copy"
    source.write_bytes(IMAGE)

    def damage(stream: BinaryIO) -> None:
        stream.seek(0)
        stream.write(MAGIC + encode(((b"key", Value(b"x")),)))
        stream.flush()

    monkeypatch.setattr(backup, "sync", damage)
    with pytest.raises(ValueError, match="digest mismatch"):
        backup.restore(source, path, 1024)
    assert list(tmp_path.iterdir()) == [source] and source.read_bytes() == IMAGE


def test_restore_rejects_fifo_and_dangling_destination(tmp_path: Path) -> None:
    source, path = tmp_path / "source", tmp_path / "copy"
    os.mkfifo(source)
    with pytest.raises(OSError, match="regular"):
        backup.restore(source, path, 1024)
    assert list(tmp_path.iterdir()) == [source]
    path.symlink_to(tmp_path / "missing")
    with pytest.raises(FileExistsError):
        backup.restore(source, path, 1024)
    assert path.is_symlink()


@pytest.mark.parametrize("name", ["db.lock", "db.rewrite", ".rewrite", ".lock"])
def test_reserved_output_names_preserve_recoverable_input(
    tmp_path: Path, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(backup, "download", write_image)
    path = tmp_path / name
    source = tmp_path / "saved"
    source.write_bytes(IMAGE)
    with pytest.raises(ValueError, match="reserved"):
        backup.create(path, 1, 1024)
    with pytest.raises(ValueError, match="reserved"):
        backup.restore(source, path, 1024)
    assert list(tmp_path.iterdir()) == [source]
    source.rename(path)
    assert backup.restore(path, source, 1024, DIGEST)["keys"] == 1
    assert source.read_bytes() == path.read_bytes() == IMAGE


@pytest.mark.parametrize("restore", [False, True])
def test_replaced_temporary_name_is_not_published_or_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore: bool
) -> None:
    source, dest = tmp_path / "source", tmp_path / "copy"
    source.write_bytes(IMAGE)
    verify = backup.check

    def replace_temp(stream: BinaryIO, budget: int, expected: str | None) -> dict[str, int | str]:
        report = verify(stream, budget, expected)
        temp = next(tmp_path.glob(".pyraof-*"))
        temp.rename(tmp_path / "verified")
        temp.write_bytes(b"z" * len(IMAGE))
        return report

    monkeypatch.setattr(backup, "download", write_image)
    monkeypatch.setattr(backup, "check", replace_temp)
    with pytest.raises(OSError, match="changed"):
        if restore:
            backup.restore(source, dest, 1024, DIGEST)
        else:
            backup.create(dest, 6379, 1024)
    assert not dest.exists()
    assert next(tmp_path.glob(".pyraof-*")).read_bytes() == b"z" * len(IMAGE)
    assert (tmp_path / "verified").read_bytes() == source.read_bytes() == IMAGE


@pytest.mark.parametrize("replace", [False, True])
def test_backup_does_not_confirm_changed_destination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, replace: bool
) -> None:
    dest = tmp_path / "copy"
    monkeypatch.setattr(backup, "download", write_image)

    def change(path: Path) -> None:
        if replace:
            path.rename(tmp_path / "verified")
            path.write_bytes(b"z" * len(IMAGE))
        else:
            path.write_bytes(MAGIC)
        sync_directory(path)

    monkeypatch.setattr(backup, "sync_directory", change)
    with pytest.raises(OSError, match="changed"):
        backup.create(dest, 6379, 1024)
    assert dest.read_bytes() == (b"z" * len(IMAGE) if replace else MAGIC)


def test_restore_rechecks_image_after_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, dest = tmp_path / "saved", tmp_path / "restored"
    source.write_bytes(IMAGE)
    verify = backup.check

    def alter(stream: BinaryIO, budget: int, expected: str | None) -> dict[str, int | str]:
        report = verify(stream, budget, expected)
        stream.seek(0)
        stream.write(MAGIC + encode(((b"key", Value(b"z")),)))
        stream.flush()
        os.utime(stream.fileno(), (1, 1))
        return report

    monkeypatch.setattr(backup, "check", alter)
    with pytest.raises(OSError, match="changed"):
        backup.restore(source, dest, 1024)
    assert list(tmp_path.iterdir()) == [source]
