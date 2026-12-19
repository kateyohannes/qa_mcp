"""Build a temporary git repo whose commits match the Phase 6 classification table."""

import os
import subprocess
from pathlib import Path

_OPENAPI = """openapi: "3.0.0"
info: {title: order, version: "1.0.0"}
paths:
  /orders:
    get:
      summary: list
      responses:
        "200": {description: ok}
"""

_LISTENER = """public class Listener {
  @KafkaListener(topics = "order.created")
  public void on(String body) {}
}
"""

_MAP = """schema_version: 1
repos:
  shop: {{url: local, local_path: "{path}"}}
services:
  order-svc:
    repo: shop
    paths: ["services/order/**"]
    last_analyzed_sha: "{sha}"
    depends_on: [lib-kafka-client]
    publishes: [order.created]
    consumes: [payment.completed]
    secrets: {{}}
  payment-svc:
    repo: shop
    paths: ["services/payment/**"]
    last_analyzed_sha: "{sha}"
    depends_on: [lib-kafka-client]
    publishes: [payment.completed]
    consumes: [order.created]
libraries:
  lib-kafka-client:
    repo: shop
    paths: ["libs/kafka-client/**"]
flows: []
"""


def build_repo(root: Path) -> dict[str, str]:
    root.mkdir(parents=True, exist_ok=True)
    _git(root, "init", "-b", "main")
    _write(root, "services/order/README.md", "# orders\n")
    _write(root, "services/order/openapi.yaml", _OPENAPI)
    _write(root, "services/order/Listener.java", _LISTENER)
    _write(root, "services/order/Note.java", "public class Note {}\n")
    _write(root, "services/order/db/migration/V1__init.sql", "CREATE TABLE orders (id int);\n")
    _write(root, "services/payment/Pay.java", "public class Pay {}\n")
    _write(root, "libs/kafka-client/Client.java", "public class Client {}\n")
    _write(root, "service-map.yaml", "schema_version: 1\nservices: {}\n")
    base = _commit(root, "base")
    _write(root, "service-map.yaml", _MAP.format(path=root, sha=base))
    base = _commit(root, "map")
    commits = {"base": base}
    commits["readme"] = _branch(
        root, "readme", base, "services/order/README.md", "# orders\n\nmore\n"
    )
    openapi = _OPENAPI + (
        "    post:\n      summary: create\n      responses:\n"
        '        "201": {description: created}\n'
    )
    commits["openapi"] = _branch(root, "openapi", base, "services/order/openapi.yaml", openapi)
    commits["migration"] = _branch(
        root,
        "migration",
        base,
        "services/order/db/migration/V2__tickets.sql",
        "CREATE TABLE tickets (id int);\n",
    )
    listener = _LISTENER.replace("order.created", "order.placed")
    commits["topic"] = _branch(root, "topic", base, "services/order/Listener.java", listener)
    commits["library"] = _branch(
        root, "library", base, "libs/kafka-client/Client.java", "public class Client { int n; }\n"
    )
    _git(root, "checkout", "-B", "rename", base)
    _git(root, "mv", "services/order/Note.java", "services/order/Moved.java")
    commits["rename"] = _commit(root, "rename")
    _git(root, "checkout", "main")
    return commits


def _branch(root: Path, name: str, start: str, path: str, text: str) -> str:
    _git(root, "checkout", "-B", name, start)
    _write(root, path, text)
    sha = _commit(root, name)
    _git(root, "checkout", "main")
    return sha


def _write(root: Path, path: str, text: str) -> None:
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")


def _commit(root: Path, message: str) -> str:
    _git(root, "add", "-A")
    _git(root, "commit", "-m", message)
    return _git(root, "rev-parse", "HEAD").strip()


def _git(root: Path, *args: str) -> str:
    env = os.environ.copy()
    env["GIT_AUTHOR_NAME"] = "qa-mcp"
    env["GIT_AUTHOR_EMAIL"] = "qa-mcp@localhost"
    env["GIT_COMMITTER_NAME"] = "qa-mcp"
    env["GIT_COMMITTER_EMAIL"] = "qa-mcp@localhost"
    completed = subprocess.run(
        ["git", "-C", str(root), *args],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )
    if completed.returncode != 0:
        raise RuntimeError(completed.stderr.strip() or f"git {' '.join(args)} failed")
    return completed.stdout
