"""Bounded write churn on a private Linux server, followed by a restore drill."""

import argparse
import hashlib
import json
import os
import shutil
import tempfile
from collections.abc import Callable
from pathlib import Path
from time import perf_counter, sleep

from redis import Redis

from benchmarks.run import server
from pyredisearch.backup import restore
from pyredisearch.persistence.disk import replay
from pyredisearch.storage.store import Store, Value

DOCUMENTS = 1024
WORDS = 32
BATCH = 16


def token(version: int, n: int) -> str:
    return f"mã{version:010d}t{n:02d}"


def document(version: int) -> bytes:
    return " ".join(token(version, n) for n in range(WORDS)).encode()


def resume(source: Path, path: Path) -> tuple[int, str]:
    """Only resume a complete rotation or a contiguous initial prefix on a private copy."""
    store = Store(clock=lambda: 0)
    report = restore(source, path, store.budget)
    with path.open("rb") as stream:
        replay(stream, store, repair=False)
    if not 0 < len(store.nodes) <= DOCUMENTS:
        raise ValueError("expected nonempty soak data")
    # Derive the next version from the journal, not a possibly stale sample.
    prefix = "mã".encode()
    versions = []
    for _, value in store.items():
        raw = value.data.removeprefix(prefix).partition(b"t")[0]
        if not raw.isdigit() or len(raw) > 19:
            raise ValueError("invalid soak version")
        versions.append(int(raw))
    writes = max(versions) + 1
    live = min(writes, DOCUMENTS)
    if len(versions) != live:
        raise ValueError("incomplete soak rotation")
    for i in range(writes - live, writes):
        if store.get(str(i % DOCUMENTS).encode()) != Value(document(i), True):
            raise ValueError("invalid soak document")
    return writes, str(report["sha256"])


def check(client: Redis, writes: int) -> None:
    live = min(DOCUMENTS, writes)
    info = client.info()
    if (
        not isinstance(info, dict)
        or info["aof_failed"]
        or info["aof_rewrite_status"] == "failed"
        or info["keys"] != live
        or info["documents"] != live
        or info["terms"] != live * WORDS
        or info["evicted_keys"]
    ):
        raise RuntimeError("journal or index invariant failed")
    # The last rotation covers every live slot exactly once.
    for start in range(writes - live, writes, 128):
        with client.pipeline(transaction=False) as pipe:
            send: Callable[..., object] = pipe.execute_command
            expected = []
            for i in range(start, min(start + 128, writes)):
                send("FT.SEARCH", token(i, 0), "LIMIT", 0, 1)
                expected.append([1, str(i % DOCUMENTS).encode()])
            if pipe.execute() != expected:
                raise RuntimeError("missing or stale document")


def run(path: Path, seconds: int, interval: int, mode: str, source: Path | None = None) -> None:
    initial, source_digest = resume(source, path) if source else (0, "")
    writes, rewrites = initial, 0
    origin = {"initial_writes": initial, "source_sha256": source_digest} if source else {}
    with server(path, mode) as (port, _, pid):
        with Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=20) as client:
            call: Callable[..., object] = client.execute_command
            if source:
                check(client, writes)
            last_size = path.stat().st_size if source else 0
            start = previous = perf_counter()
            max_frames = max_bytes = 0
            while True:
                with client.pipeline(transaction=False) as pipe:
                    send: Callable[..., object] = pipe.execute_command
                    for i in range(writes, writes + BATCH):
                        send("FT.ADD", i % DOCUMENTS, document(i))
                    pipe.info()
                    *acks, info = pipe.execute()
                if acks != [b"OK"] * BATCH:
                    raise RuntimeError("write rejected")
                writes += BATCH
                max_frames = max(max_frames, info["aof_queued_frames"])
                max_bytes = max(max_bytes, info["aof_pending_bytes"])
                now = perf_counter()
                done = now - start >= seconds
                if done or now - previous >= interval:
                    check(client, writes)
                    size = path.stat().st_size
                    pages = int(Path(f"/proc/{pid}/statm").read_text().split()[1])
                    print(
                        json.dumps(
                            {
                                **origin,
                                "seconds": round(now - start, 3),
                                "writes": writes,
                                "rss_bytes": pages * os.sysconf("SC_PAGE_SIZE"),
                                "logical_bytes": info["used_memory"],
                                "aof_bytes": size,
                                "net_bytes_s": round((size - last_size) / (now - previous)),
                                "max_queued_frames": max_frames,
                                "max_pending_bytes": max_bytes,
                                "rewrite_status": info["aof_rewrite_status"],
                            }
                        ),
                        flush=True,
                    )
                    if done:
                        break
                    if info["aof_rewrite_status"] != "running":
                        call("BGREWRITEAOF")
                        rewrites += 1
                    previous, last_size = now, size
                    max_frames = max_bytes = 0
                sleep(0.1)
        stopping = perf_counter()
    shutdown = perf_counter() - stopping
    copy = path.with_name(path.name + ".copy")
    shutil.copyfile(path, copy)
    with (
        server(copy, mode) as (port, startup, _),
        Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=20) as restored,
    ):
        check(restored, writes)
    with path.open("rb") as original, copy.open("rb") as restored_log:
        digest = hashlib.file_digest(original, "sha256").hexdigest()
        if digest != hashlib.file_digest(restored_log, "sha256").hexdigest():
            raise RuntimeError("restored log differs from original")
    print(
        json.dumps(
            {
                **origin,
                "fsync": mode,
                "sha256": digest,
                "rewrites_requested": rewrites,
                "shutdown_ms": round(shutdown * 1000, 3),
                "restore_ms": round(startup * 1000, 3),
                "verified_documents": min(writes, DOCUMENTS),
            }
        ),
        flush=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--interval", type=int, default=10)
    parser.add_argument("--fsync", choices=["always", "everysec", "no"], default="everysec")
    parser.add_argument("--state-dir", type=Path, help="Keep journals in a new private directory")
    parser.add_argument("--resume-from", type=Path, help="Copy and validate a stopped soak journal")
    args = parser.parse_args()
    if min(args.interval, args.seconds) <= 0:
        parser.error("duration and interval must be positive")
    if args.state_dir is not None:
        try:
            args.state_dir.mkdir(mode=0o700)
        except FileExistsError:
            parser.error("state directory already exists")
        except OSError as exc:
            parser.error(str(exc))
        run(args.state_dir / "soak.aof", args.seconds, args.interval, args.fsync, args.resume_from)
        return
    with tempfile.TemporaryDirectory() as temp:
        run(Path(temp) / "soak.aof", args.seconds, args.interval, args.fsync, args.resume_from)


if __name__ == "__main__":
    main()
