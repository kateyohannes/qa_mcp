"""Resolve env:, file:, and vault: references. Never return them to a tool."""

import os
from pathlib import Path
from typing import Any

from dotenv import dotenv_values

from qa_mcp.optional import need
from qa_mcp.secrets.redact import REDACTOR, Redactor


class SecretResolver:
    """Cache resolved values for one run. A new resolver starts empty."""

    def __init__(self, vault_client: Any | None = None, redactor: Redactor | None = None) -> None:
        self.vault_client = vault_client
        self.redactor = redactor or REDACTOR
        self._cache: dict[str, str] = {}

    def resolve(self, ref: str) -> str:
        cached = self._cache.get(ref)
        if cached is not None:
            return cached
        scheme, separator, rest = ref.partition(":")
        if not separator:
            raise ValueError(f"secret ref {ref!r} has no scheme")
        handlers = {"env": self._env, "file": self._file, "vault": self._vault}
        try:
            handler = handlers[scheme]
        except KeyError as exc:
            raise ValueError(f"unknown secret scheme {scheme!r}") from exc
        value = handler(rest)
        self.redactor.register(value)
        self._cache[ref] = value
        return value

    def _env(self, name: str) -> str:
        value = os.environ.get(name)
        if not value:
            raise KeyError(name)
        return value

    def _file(self, rest: str) -> str:
        path_text, separator, key = rest.partition("#")
        if not separator or not key:
            raise ValueError(f"file ref {rest!r} must look like file:.env#NAME")
        path = Path(path_text)
        if not path.is_file():
            raise FileNotFoundError(path_text)
        value = dotenv_values(path).get(key)
        if not value:
            raise KeyError(key)
        return value

    def _vault(self, rest: str) -> str:
        path_part, separator, key = rest.partition("#")
        mount, slash, path = path_part.partition("/")
        if not separator or not key or not slash or not path:
            raise ValueError(f"vault ref {rest!r} must look like vault:<mount>/<path>#<key>")
        client = self.vault_client if self.vault_client is not None else build_vault_client()
        if client is None:
            raise RuntimeError("vault client is not configured")
        payload = client.secrets.kv.v2.read_secret_version(mount_point=mount, path=path)
        data = payload["data"]["data"]
        value = data.get(key)
        if not isinstance(value, str) or not value:
            raise KeyError(key)
        return value


def build_vault_client() -> Any | None:
    addr = os.environ.get("VAULT_ADDR")
    token = os.environ.get("VAULT_TOKEN")
    role_id = os.environ.get("VAULT_ROLE_ID")
    secret_id = os.environ.get("VAULT_SECRET_ID")
    if not addr and not token and not role_id:
        return None
    need("hvac")
    import hvac

    client = hvac.Client(url=addr, token=token)
    if not token and role_id and secret_id:
        client.auth.approle.login(role_id=role_id, secret_id=secret_id)
    return client
