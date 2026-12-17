"""Read-only probe result. The write is rolled back by the caller."""


def probe_decision(write_succeeded: bool, *, strict: bool) -> str:
    if not write_succeeded:
        return "ok"
    if strict:
        return "refuse"
    return "warn"
