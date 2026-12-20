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


@pytest.mark.chaos
def test_interrupted_transaction_pipeline_restores_a_consistent_prefix(tmp_path: Path) -> None:
    """Unobserved EXECs may survive, but no counter, receipt or document may tear."""
    from pyredisearch.protocol.resp import NIL, OK, array, bulk, integer

    path = tmp_path / "batches"
    child, sock = launch(path)
    confirmed = 0
    try:
        with sock, sock.makefile("rb") as reader:
            sock.sendall(encode((b"MSETNX", b"seq", b"0", b"left", b"0", b"right", b"0")))
            assert reader.readline() == integer(1)
            for start in range(1, 257, 64):
                batch = bytearray()
                for i in range(start, start + 64):
                    value = str(i).encode()
                    for command in (
                        (b"MULTI",),
                        (b"INCR", b"seq"),
                        (b"MSET", b"left", value, b"right", value),
                        (b"MSETNX", b"receipt:" + value, value),
                        (b"FT.ADD", b"doc", b"event version" + value),
                        (b"EXEC",),
                    ):
                        batch.extend(encode(command))
                sock.sendall(batch)
                for i in range(start, start + (13 if start == 193 else 64)):
                    expected = OK + b"+QUEUED\r\n" * 4 + array((integer(i), OK, integer(1), OK))
                    assert reader.read(len(expected)) == expected
                    confirmed = i
            child.kill()
            child.wait(timeout=5)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)

    child, sock = launch(path)
    try:
        with sock, sock.makefile("rb") as reader:
            sock.sendall(encode((b"GET", b"seq")))
            length = reader.readline()
            assert length.startswith(b"$")
            value = reader.readline().removesuffix(b"\r\n")
            recovered = int(value)
            assert confirmed == 205 and confirmed <= recovered <= 256
            sock.sendall(encode((b"MGET", b"left", b"right")))
            pair = array((bulk(value), bulk(value)))
            assert reader.read(len(pair)) == pair
            # Check every receipt, including the first missing key after the cut.
            for start in (1, 129):
                numbers = range(start, start + 128)
                args = tuple(b"receipt:" + str(i).encode() for i in numbers)
                sock.sendall(encode((b"MGET", *args)))
                replies = array(bulk(str(i).encode()) if i <= recovered else NIL for i in numbers)
                assert reader.read(len(replies)) == replies
            for query, total in (
                (b"version" + value, 1),
                (b"version" + str(recovered - 1).encode(), 0),
                (b"event", 1),
            ):
                sock.sendall(encode((b"FT.SEARCH", query, b"LIMIT", b"0", b"0")))
                count = array((integer(total),))
                assert reader.read(len(count)) == count
    finally:
        child.terminate()
        child.wait(timeout=5)
