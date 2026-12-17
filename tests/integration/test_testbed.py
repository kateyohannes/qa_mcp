"""Smoke checks for the local test bed. Requires `docker compose up` and seed.sh."""

import json
import subprocess
import time
import urllib.request
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "-f", str(ROOT / "testbed/docker-compose.yml")]

pytestmark = pytest.mark.integration


def _exec(*args: str) -> str:
    completed = subprocess.run(
        [*COMPOSE, "exec", "-T", *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout


def test_postgres_wal_level_is_logical() -> None:
    out = _exec("postgres", "psql", "-U", "qa", "-d", "shop", "-tAc", "SHOW wal_level")
    assert out.strip() == "logical"


def test_mongo_replica_set_is_up() -> None:
    out = _exec("mongo", "mongosh", "--quiet", "--eval", "rs.status().ok")
    assert out.strip() == "1"


def test_redpanda_has_order_created_topic() -> None:
    out = _exec("redpanda", "rpk", "topic", "list")
    assert "order.created" in out


def test_redis_keyspace_notifications() -> None:
    out = _exec("redis", "redis-cli", "CONFIG", "GET", "notify-keyspace-events")
    assert "K" in out
    assert "E" in out


def test_vault_secret_is_readable() -> None:
    out = _exec(
        "-e",
        "VAULT_ADDR=http://127.0.0.1:8200",
        "-e",
        "VAULT_TOKEN=dev-only-token",
        "vault",
        "vault",
        "kv",
        "get",
        "-format=json",
        "secret/shop/postgres",
    )
    payload = json.loads(out)
    assert payload["data"]["data"]["username"] == "qa"
    assert payload["data"]["data"]["password"] == "qa-pg-Local-7731"


def test_order_creates_a_payment_row() -> None:
    body = json.dumps({"event_id": 42, "qty": 1}).encode()
    request = urllib.request.Request(
        "http://127.0.0.1:8001/orders",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        payload = json.loads(response.read().decode())
        assert response.status == 201
    order_id = payload["id"]

    deadline = time.time() + 5
    while time.time() < deadline:
        count = _exec(
            "postgres",
            "psql",
            "-U",
            "qa",
            "-d",
            "shop",
            "-tAc",
            f"SELECT count(*) FROM payments WHERE order_id = {int(order_id)}",
        ).strip()
        if count == "1":
            return
        time.sleep(0.25)
    pytest.fail(f"payment row for order {order_id} did not appear within 5s")
