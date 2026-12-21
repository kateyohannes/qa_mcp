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
-- Logical decoding sends only the primary key of the old row by default; `delta` needs it all.
ALTER TABLE seats REPLICA IDENTITY FULL;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS trace_id TEXT;
CREATE TABLE IF NOT EXISTS notifications (
  id BIGSERIAL PRIMARY KEY,
  order_id BIGINT NOT NULL,
  event_id INT NOT NULL,
  channel TEXT NOT NULL,
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS customers (
  id BIGSERIAL PRIMARY KEY,
  email TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'active',
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS addresses (
  id BIGSERIAL PRIMARY KEY,
  customer_id BIGINT NOT NULL REFERENCES customers(id),
  line1 TEXT NOT NULL,
  city TEXT NOT NULL,
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS venues (
  id BIGSERIAL PRIMARY KEY,
  name TEXT NOT NULL,
  city TEXT NOT NULL,
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS events (
  id BIGSERIAL PRIMARY KEY,
  venue_id BIGINT NOT NULL REFERENCES venues(id),
  name TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'draft',
  price_cents INT NOT NULL DEFAULT 0,
  capacity INT NOT NULL,
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
SELECT setval(
  pg_get_serial_sequence('events', 'id'),
  GREATEST(1000, COALESCE((SELECT MAX(id) FROM events), 1))
);
CREATE TABLE IF NOT EXISTS holds (
  id BIGSERIAL PRIMARY KEY,
  event_id INT NOT NULL,
  customer_id BIGINT NOT NULL,
  qty INT NOT NULL,
  status TEXT NOT NULL DEFAULT 'active',
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS order_items (
  id BIGSERIAL PRIMARY KEY,
  order_id BIGINT NOT NULL,
  event_id INT NOT NULL,
  qty INT NOT NULL,
  price_cents INT NOT NULL,
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS checkouts (
  id BIGSERIAL PRIMARY KEY,
  customer_id BIGINT NOT NULL,
  order_id BIGINT NOT NULL,
  hold_id BIGINT NOT NULL,
  status TEXT NOT NULL DEFAULT 'placed',
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ledger_entries (
  id BIGSERIAL PRIMARY KEY,
  payment_id BIGINT NOT NULL,
  order_id BIGINT NOT NULL,
  amount_cents INT NOT NULL,
  kind TEXT NOT NULL,
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS refunds (
  id BIGSERIAL PRIMARY KEY,
  payment_id BIGINT NOT NULL,
  amount_cents INT NOT NULL,
  status TEXT NOT NULL DEFAULT 'refunded',
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS delivery_attempts (
  id BIGSERIAL PRIMARY KEY,
  notification_id BIGINT NOT NULL,
  channel TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'sent',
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
