"""Decide whether worker memory stayed flat after warm-up."""

import os
import subprocess
import time


def rss_mb() -> float:
    raw = subprocess.check_output(["ps", "-o", "rss=", "-p", str(os.getpid())], text=True)
    return int(raw.strip() or "0") / 1024


def run_soak(seconds: float, *, sample_every: float = 1.0) -> dict[str, object]:
    """Loop bounded work for `seconds` and sample this process RSS."""
    samples: list[float] = []
    deadline = time.time() + seconds
    next_sample = 0.0
    while time.time() < deadline:
        payload = {"n": list(range(200))}
        encoded = str(payload)
        del encoded
        now = time.time()
        if now >= next_sample:
            samples.append(round(rss_mb(), 3))
            next_sample = now + sample_every
        time.sleep(0.02)
    warmup = max(1, len(samples) // 5)
    return {
        "seconds": seconds,
        "samples": samples,
        "warmup": warmup,
        "grew": memory_grew(samples, warmup=warmup),
    }


def memory_grew(samples: list[float], *, warmup: int = 1, limit: float = 0.10) -> bool:
    """True when RSS after warm-up grows by more than `limit` over the first kept sample."""
    body = samples[warmup:]
    if len(body) < 2 or body[0] <= 0:
        return False
    return max(body) > body[0] * (1 + limit)
