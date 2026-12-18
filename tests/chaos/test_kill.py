"""Observe ACKs from outside a process. Only kill our own child process."""

import socket
import subprocess
import sys
from pathlib import Path

import pytest

from pyredisearch.protocol.resp import encode


def launch(path: Path) -> tuple[subprocess.Popen[bytes], socket.socket]:
    child = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "pyredisearch",
            "--port",
            "0",
            "--aof",
            str(path),
            "--fsync",
            "always",
        ],
        stdout=subprocess.PIPE,
    )
    try:
        assert child.stdout is not None
        line = child.stdout.readline()
        assert line.startswith(b"READY ")
        return child, socket.create_connection(("127.0.0.1", int(line.split()[2])), timeout=10)
    except BaseException:
        child.kill()
        child.wait()
        raise


@pytest.mark.chaos
def test_kill_during_writes(tmp_path: Path) -> None:
    path = tmp_path / "data" / "db" / "log"
    child, sock = launch(path)
    acknowledged: list[bytes] = []
    try:
        with sock, sock.makefile("rb") as reader:
            for first in range(0, 10000, 100):
                keys = [str(i).encode() for i in range(first, first + 100)]
                sock.sendall(b"".join(encode((b"SET", k, b"v" + k)) for k in keys))
                for key in keys:
                    assert reader.readline() == b"+OK\r\n"
                    acknowledged.append(key)
            # Additional unacknowledged, disjoint writes race with the kill.
            sock.sendall(b"".join(encode((b"SET", b"other" + k, k)) for k in keys))
            child.kill()
            child.wait(timeout=5)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    child, sock = launch(path)
    try:
        with sock, sock.makefile("rb") as reader:
            for offset in range(0, len(acknowledged), 100):
                chunk = acknowledged[offset : offset + 100]
                sock.sendall(b"".join(encode((b"GET", k)) for k in chunk))
                for key in chunk:
                    value = b"v" + key
                    assert reader.readline() == b"$%d\r\n" % len(value)
                    assert reader.read(len(value) + 2) == value + b"\r\n"
        assert len(acknowledged) == 10000
    finally:
        child.terminate()
        child.wait(timeout=5)
