import hashlib
import json
import stat
import sys
from pathlib import Path

import pytest

from benchmarks import soak


def test_soak_keeps_verifiable_private_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    folder = tmp_path / "run"
    monkeypatch.setattr(
        sys, "argv", ["soak", "--seconds", "1", "--interval", "10", "--state-dir", str(folder)]
    )
    soak.main()
    sample, report = map(json.loads, capsys.readouterr().out.splitlines())
    assert report["verified_documents"] == min(sample["writes"], soak.DOCUMENTS)
    assert stat.S_IMODE(folder.stat().st_mode) == 0o700
    image = folder / "soak.aof"
    assert image.stat().st_size > 0
    assert hashlib.sha256(image.read_bytes()).hexdigest() == report["sha256"]
    assert image.read_bytes() == (folder / "soak.aof.copy").read_bytes()
    with pytest.raises(SystemExit, match="2"):
        soak.main()
    assert "already exists" in capsys.readouterr().err
    assert image.read_bytes() == (folder / "soak.aof.copy").read_bytes()


def test_soak_keeps_the_original_if_interrupted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "run"
    monkeypatch.setattr(sys, "argv", ["soak", "--seconds", "1", "--state-dir", str(folder)])

    def stop(client: object, writes: int) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(soak, "check", stop)
    with pytest.raises(KeyboardInterrupt):
        soak.main()
    assert (folder / "soak.aof").stat().st_size > 0
    assert not (folder / "soak.aof.copy").exists()


def test_resume_checks_wrapped_slots_and_never_writes_to_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from pyredisearch.persistence.codec import MAGIC, encode
    from pyredisearch.storage.store import Value

    source = tmp_path / "source"
    folder = tmp_path / "next"
    monkeypatch.setattr(soak, "DOCUMENTS", 32)
    # A stopped process need not end exactly on a benchmark batch boundary.
    image = bytearray(MAGIC)
    for i in range(35):
        body = " ".join(soak.token(i, n) for n in range(soak.WORDS)).encode()
        image.extend(encode(((str(i % 32).encode(), Value(body, True)),)))
    source.write_bytes(image)
    monkeypatch.setattr(
        sys,
        "argv",
        ["soak", "--resume-from", str(source), "--state-dir", str(folder), "--seconds", "1"],
    )
    soak.main()
    sample, report = map(json.loads, capsys.readouterr().out.splitlines())
    assert sample["initial_writes"] == 35
    assert sample["source_sha256"] == report["source_sha256"]
    assert sample["writes"] > 35 and (sample["writes"] - 35) % soak.BATCH == 0
    assert report["initial_writes"] == 35 and report["verified_documents"] == 32
    assert report["source_sha256"] == hashlib.sha256(image).hexdigest()
    assert source.read_bytes() == image
    assert (folder / "soak.aof").read_bytes().startswith(image)
    assert (folder / "soak.aof.copy").read_bytes() == (folder / "soak.aof").read_bytes()


@pytest.mark.parametrize("fault", ["torn", "missing", "wrong-body", "ttl", "string"])
def test_resume_rejects_unverified_state_before_start(tmp_path: Path, fault: str) -> None:
    from pyredisearch.persistence.codec import MAGIC, encode
    from pyredisearch.storage.store import Value

    source = tmp_path / "source"
    body = " ".join(soak.token(1 if fault == "missing" else 0, n) for n in range(32)).encode()
    if fault == "wrong-body":
        body = body[:-1] + b"x"
    value = Value(body, fault != "string", 4_000_000_000_000 if fault == "ttl" else 0)
    image = MAGIC + encode(((b"1" if fault == "missing" else b"0", value),))
    if fault == "torn":
        image = image[:-1]
    source.write_bytes(image)
    with pytest.raises(ValueError):
        soak.resume(source, tmp_path / "new")
    assert source.read_bytes() == image
    assert not (tmp_path / "source.lock").exists()
