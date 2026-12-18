"""Identifiers that are safe to join onto a filesystem path."""

import re

RUN_ID = re.compile(r"^[0-9a-f]{32}$")
GROUP_ID = re.compile(r"^[0-9a-f]{16}$")
SERVICE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")


def validate_run_id(value: str) -> str:
    if not isinstance(value, str) or RUN_ID.fullmatch(value) is None:
        raise ValueError("invalid run_id")
    return value


def validate_group_id(value: str) -> str:
    if not isinstance(value, str) or GROUP_ID.fullmatch(value) is None:
        raise ValueError("invalid group_id")
    return value


def validate_service(value: str) -> str:
    if not isinstance(value, str) or SERVICE.fullmatch(value) is None:
        raise ValueError("invalid service")
    return value
