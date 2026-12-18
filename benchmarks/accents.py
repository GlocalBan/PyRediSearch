"""Measure search expansion with identical expected IDs, scores and hit counts."""

import argparse
import json
import tempfile
from collections.abc import Callable
from pathlib import Path
from time import perf_counter_ns

from redis import Redis

from benchmarks.run import server, stats

SPELLINGS = ("máy", "mây", "may", "mày")


def measure(path: Path, size: int, rounds: int, exact_only: bool) -> dict[str, object]:
    with (
        server(path, "everysec") as (port, _, _),
        Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=20) as client,
    ):
        for start in range(0, size, 128):
            with client.pipeline(transaction=False) as pipe:
                send: Callable[..., object] = pipe.execute_command
                for i in range(start, min(start + 128, size)):
                    text = f"dữ liệu {SPELLINGS[i % len(SPELLINGS)]} mã{i % 1000}"
                    send("FT.ADD", f"d{i:05d}", text)
                if any(x != b"OK" for x in pipe.execute()):
                    raise RuntimeError("document rejected")

        call: Callable[..., list[object]] = client.execute_command
        out: dict[str, object] = {
            "documents": size,
            "samples": rounds,
            "peak_before": client.info()["peak_rss_bytes"],
        }
        for case, expected_hits, reference, folded in [
            ("rare", size // 1000, "mã17", "ma17"),
            ("single", size, "dữ", "du"),
            ("four", size, "dữ", "may"),
            ("boolean", size // 1000, "mã17 AND dữ", "ma17 AND may"),
        ]:
            options = ("WITHSCORES", "LIMIT", 0, 10)
            expected = call("FT.SEARCH", reference, *options)
            if expected[0] != expected_hits:
                raise RuntimeError("invalid reference")
            timings: dict[str, list[int]] = {"exact": []}
            if not exact_only:
                timings["folded"] = []
            order = list(timings)
            for i in range(rounds + 10):
                order.reverse()
                for mode in order:
                    args = (reference,) if mode == "exact" else (folded, "NOACCENTS")
                    t0 = perf_counter_ns()
                    result = call("FT.SEARCH", *args, *options)
                    elapsed = perf_counter_ns() - t0
                    if result != expected:
                        raise RuntimeError(f"mismatched ranking in {case}")
                    if i >= 10:
                        timings[mode].append(elapsed)
            out[case] = {mode: stats(values) for mode, values in timings.items()}
        out["peak_after"] = client.info()["peak_rss_bytes"]
        return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--exact-only", action="store_true")
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("runs must be positive")
    size, rounds = (1000, 10) if args.quick else (50000, 120)
    for _ in range(args.runs):
        with tempfile.TemporaryDirectory() as temp:
            print(
                json.dumps(measure(Path(temp) / "log", size, rounds, args.exact_only)), flush=True
            )


if __name__ == "__main__":
    main()
