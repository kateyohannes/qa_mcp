#!/usr/bin/env bash
# Seed the local test bed: tables, topics, a Vault secret, and a Redis seat counter.
set -euo pipefail
cd "$(dirname "$0")"

compose() {
  docker compose -f docker-compose.yml "$@"
}

echo "waiting for postgres"
for _ in $(seq 1 60); do
  if compose exec -T postgres pg_isready -U qa >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

# qa-mcp's own run store on Postgres (QA_MCP_DB), kept apart from the system under test.
if ! compose exec -T postgres psql -U qa -d shop -tAc "SELECT 1 FROM pg_database WHERE datname='qa_store'" | grep -q 1; then
  compose exec -T postgres psql -U qa -d shop -c "CREATE DATABASE qa_store"
fi

compose exec -T postgres psql -U qa -d shop <<'SQL'
CREATE TABLE IF NOT EXISTS orders (
  id BIGSERIAL PRIMARY KEY,
  event_id INT NOT NULL,
  qty INT NOT NULL,
  status TEXT NOT NULL DEFAULT 'created',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS seats (
  event_id INT PRIMARY KEY,
  available INT NOT NULL
);
INSERT INTO seats (event_id, available) VALUES (42, 100)
ON CONFLICT (event_id) DO NOTHING;
CREATE TABLE IF NOT EXISTS payments (
  id BIGSERIAL PRIMARY KEY,
  order_id BIGINT NOT NULL,
  status TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE orders ADD COLUMN IF NOT EXISTS trace_id TEXT;
ALTER TABLE seats ADD COLUMN IF NOT EXISTS trace_id TEXT;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS trace_id TEXT;
CREATE TABLE IF NOT EXISTS notifications (
  id BIGSERIAL PRIMARY KEY,
  order_id BIGINT NOT NULL,
  event_id INT NOT NULL,
  channel TEXT NOT NULL,
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
SQL

echo "waiting for mongo replica set"
for _ in $(seq 1 60); do
  if compose exec -T mongo mongosh --quiet --eval "rs.status().ok" | grep -q '^1$'; then
    break
  fi
  sleep 1
done
compose exec -T mongo mongosh --quiet --eval 'db.getSiblingDB("audit").createCollection("logs")' || true

echo "creating kafka topics"
for topic in order.created payment.completed order.dlq notification.sent; do
  compose exec -T redpanda rpk topic create "$topic" --partitions 1 --replicas 1 || true
done

echo "writing vault secret"
compose exec -T \
  -e VAULT_ADDR=http://127.0.0.1:8200 \
  -e VAULT_TOKEN=dev-only-token \
  vault vault kv put secret/shop/postgres username=qa password=qa-pg-Local-7731

compose exec -T redis redis-cli SET event:42:available 100

if compose ps --services --status running 2>/dev/null | grep -qx connect; then
  echo "registering debezium postgres connector (cdc profile)"
  ./debezium/register.sh http://localhost:8083 qa-postgres debezium/postgres-connector.json
fi
if compose ps --services --status running 2>/dev/null | grep -qx connect-oracle; then
  echo "registering debezium oracle connector (oracle-cdc profile)"
  ./debezium/register.sh http://localhost:8084 qa-oracle debezium/oracle-connector.json
fi

echo "seeded"
