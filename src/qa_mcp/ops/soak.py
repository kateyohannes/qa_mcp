"""Decide whether worker memory stayed flat after warm-up."""


def memory_grew(samples: list[float], *, warmup: int = 1, limit: float = 0.10) -> bool:
    """True when RSS after warm-up grows by more than `limit` over the first kept sample."""
    body = samples[warmup:]
    if len(body) < 2 or body[0] <= 0:
        return False
    return max(body) > body[0] * (1 + limit)
