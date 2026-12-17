"""Mask secret values in tool output, logs, and errors."""

from typing import Any

SENSITIVE_HEADERS = {"authorization", "cookie", "x-api-key"}


class Redactor:
    MASK = "***"

    def __init__(self) -> None:
        self._values: set[str] = set()

    def register(self, value: str) -> None:
        # Values shorter than 8 characters would mask ordinary words.
        if value and len(value) >= 8:
            self._values.add(value)

    def scrub(self, obj: Any) -> Any:
        if isinstance(obj, str):
            return self._scrub_text(obj)
        if isinstance(obj, dict):
            return {key: self._scrub_item(key, value) for key, value in obj.items()}
        if isinstance(obj, list):
            return [self.scrub(item) for item in obj]
        if isinstance(obj, tuple):
            return tuple(self.scrub(item) for item in obj)
        return obj

    def _scrub_item(self, key: Any, value: Any) -> Any:
        if isinstance(key, str) and key.lower() in SENSITIVE_HEADERS and isinstance(value, str):
            return self.MASK
        return self.scrub(value)

    def _scrub_text(self, text: str) -> str:
        redacted = text
        for value in sorted(self._values, key=len, reverse=True):
            redacted = redacted.replace(value, self.MASK)
        return redacted


REDACTOR = Redactor()
