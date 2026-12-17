from pathlib import Path

import pytest

from qa_mcp.secrets.redact import Redactor
from qa_mcp.secrets.resolver import SecretResolver


def test_env_file_and_vault(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("QA_USER", "qa-user-name")
    dotenv = tmp_path / ".env"
    dotenv.write_text("API_TOKEN=file-token-99\n", encoding="utf-8")

    class FakeVault:
        def __init__(self) -> None:
            self.secrets = self
            self.kv = self
            self.v2 = self
            self.calls = 0

        def read_secret_version(self, *, mount_point: str, path: str) -> dict[str, object]:
            self.calls += 1
            assert mount_point == "secret"
            assert path == "shop/postgres"
            return {"data": {"data": {"password": "vault-pass-7731"}}}

    vault = FakeVault()
    resolver = SecretResolver(vault_client=vault, redactor=Redactor())
    assert resolver.resolve("env:QA_USER") == "qa-user-name"
    assert resolver.resolve(f"file:{dotenv}#API_TOKEN") == "file-token-99"
    assert resolver.resolve("vault:secret/shop/postgres#password") == "vault-pass-7731"
    assert resolver.resolve("vault:secret/shop/postgres#password") == "vault-pass-7731"
    assert vault.calls == 1


def test_unknown_scheme() -> None:
    resolver = SecretResolver(redactor=Redactor())
    with pytest.raises(ValueError, match="unknown secret scheme"):
        resolver.resolve("ssm:qa")


def test_missing_env_is_key_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("QA_MISSING", raising=False)
    resolver = SecretResolver(redactor=Redactor())
    with pytest.raises(KeyError):
        resolver.resolve("env:QA_MISSING")
