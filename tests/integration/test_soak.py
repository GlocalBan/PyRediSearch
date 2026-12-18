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
