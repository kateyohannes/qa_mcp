# Ticket commerce integration lab

Run from the repository root with Docker Compose v2 and the QA-MCP Python environment:

```sh
docker build -t qa-ticket-db:local testbed/postgres
docker build -t qa-ticket-commerce:local testbed/commerce
uv run --all-extras python testbed/commerce/lab.py
```

Each run creates a **new** Compose project, ten services, one PostgreSQL cluster with ten
service-owned databases, and a file-backed NATS JetStream broker. It binds random loopback
ports, generates credentials, and uses its own MCP configuration, SQLite store and reports.
It starts, closes and restarts the stdio server, checks health and readiness, then calls
`run_scenario` over MCP. It never selects the existing `local` or `platform` environments.
The runner stops its own wallet service and injects messages into its own stream. It removes
only that run's containers and volumes on exit. Run without Python `-O` (assertions are tests).

Open `reports/commerce-<run>/summary.md` for per-step results and `results.json` for plans, response excerpts, evidence,
trace IDs, broker sequences, inbox delivery attempts, acknowledgement floors and final balances.
Only trust reports with `complete: true`. The runner temporarily changes a stored payment
from 1,250 to 999 cents in the disposable wallet database, then restores it and retests.
A `FAIL` on that intentionally wrong price and a
`NOT_VERIFIED` on the missing final check are **expected controls**, not successful purchases.

## Service responsibilities

Identity exchanges a temporary customer key for revocable bearer sessions. Orders validates
the session over HTTP, accepts an order UUID as its idempotency key, and writes a pending
order and `placed` event atomically. Inventory reserves from five seats. Wallet conditionally
debits a prepaid 3,750-cent balance; the price is 1,250 cents per admission. Ledger posts
balanced entries and tickets issues one distinct admission per unit. Orders confirms only
after issuance. Inventory marks reservations sold, mailbox stores the receipt, loyalty awards
points and sales projects revenue. Audit records every domain event and its parent ID.

Insufficient funds trigger a release before cancellation. Insufficient stock cancels without
contacting wallet. All workers commit inbox, domain changes and outgoing events in one local
transaction before acknowledgement. Relays publish with stable IDs; inbox constraints handle
duplicate deliveries. Handler errors retry up to four deliveries and then go to `dead.<role>`.
Invalid event shapes are quarantined immediately. `checks.py` independently compares broker
payloads with published outbox rows and durable consumer inboxes using the read-only observer.

This is a disposable integration environment, not an internet-facing payment service.
Accounts, funds and capacity are seeded locally. PostgreSQL roles isolate writes but share a
failure domain. JetStream is single-node and unauthenticated on the isolated network/loopback.
The suite does not make external charges, deliver email, or certify high availability.
