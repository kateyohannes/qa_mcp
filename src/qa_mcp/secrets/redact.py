"""Mask secret values in tool output, logs, and errors."""

import json
import re
from typing import Any

SENSITIVE_HEADERS = {"authorization", "cookie", "set-cookie", "x-api-key", "proxy-authorization"}
_SENSITIVE = re.compile(
    r"(?:(?:password|token)(?:[_-]?hash)?|passwd|passphrase|secret|api[_-]?key|otp|"
    r"session[_-]?id|private[_-]?key)$",
    re.I,
)
_PARAM = re.compile(r"(?i)([?&](?:[\w.-]*(?:password|token|secret|api[_-]?key|otp))=)[^&#\s]+")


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
            if {"current", "new"} <= obj.keys():
                return {
                    key: self.MASK if key in {"current", "new"} else self._scrub_item(key, value)
                    for key, value in obj.items()
                }
            return {key: self._scrub_item(key, value) for key, value in obj.items()}
        if isinstance(obj, list):
            return [self.scrub(item) for item in obj]
        if isinstance(obj, tuple):
            return tuple(self.scrub(item) for item in obj)
        return obj

    def _scrub_item(self, key: Any, value: Any) -> Any:
        if isinstance(key, str) and (key.lower() in SENSITIVE_HEADERS or _SENSITIVE.search(key)):
            return self.MASK
        return self.scrub(value)

    def _scrub_text(self, text: str) -> str:
        if text.lstrip().startswith(("{", "[")):
            try:
                parsed = json.loads(text)
            except (ValueError, RecursionError):
                pass
            else:
                cleaned = self.scrub(parsed)
                if cleaned != parsed:
                    return json.dumps(cleaned, ensure_ascii=False)
        redacted = _PARAM.sub(r"\1***", text)
        redacted = re.sub(r"(?i)\bBearer\s+[^\s,;\"']+", "Bearer ***", redacted)
        redacted = re.sub(r"(://[^/\s:@]+:)[^@\s/]+@", r"\1***@", redacted)
        for value in sorted(self._values, key=len, reverse=True):
            redacted = redacted.replace(value, self.MASK)
        return redacted


REDACTOR = Redactor()
