import math
import resource
import time
from collections import deque


class Metrics:
    """Bounded, loop-local telemetry. Service time excludes journal and socket waits."""

    def __init__(self) -> None:
        self.latencies: deque[int] = deque(maxlen=2048)
        self.request_timeouts = 0
        self.tick = time.monotonic()
        self.previous = self.rate = 0

    def update(self, commands: int) -> None:
        now = time.monotonic()
        if now - self.tick >= 1:
            self.rate = round((commands - self.previous) / (now - self.tick))
            self.previous = commands
            self.tick = now

    def summary(self) -> dict[str, int]:
        samples = sorted(self.latencies)
        p95 = samples[math.ceil(0.95 * len(samples)) - 1] if samples else 0
        return {
            "request_timeouts": self.request_timeouts,
            "instantaneous_ops_per_sec": self.rate,
            "command_p95_us": p95 // 1000,
            "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
        }
