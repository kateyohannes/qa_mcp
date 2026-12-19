# 01 — Requirements

The goal is an MCP server that works as a Quality Assurance engineer.

## Capabilities

1. **Database clients** (MongoDB, Postgres, more; the target stack also uses Oracle).
   Connect to databases and detect changes across multiple tables. A single mutation can
   touch multiple tables in one database, or multiple tables across multiple databases.
   Expected changes are configured and mapped so they can be detected and asserted.
2. **Message brokers** (Kafka, NATS, Redpanda). Detect that data was published **and
   correctly consumed**, and log it.
3. **Redis**: monitor changes.
4. **Docker**: check a specific service instance's logs, health check and resource
   consumption.
5. **Vault**: load config and credentials, and also from `.env`.
6. **OpenAPI / Swagger**: understand the standard and the docs.
7. **Step-by-step endpoint execution**: chained requests where each step's output
   feeds the next.

## Expected results

1. API test
2. Functionality test
3. Load test
4. Performance test
5. Logged test results
6. Specific (targeted) testing

## Non-functional requirements (from later discussion)

- Runs as a **long-running service** handling **1000+ scenarios** with multiple test suites.
- AI is used for **understanding wiring, credentials setup, and analysis**, not for
  driving test execution.
- Once a test starts, the **MCP handles it end to end**.
- Code-change detection should use **git**, with the AI reviewing only what git finds.

## Target environment (reference)

A system of about 31 services. Kafka is the broker, Oracle and MongoDB are the primary
databases, Redis is the cache and Jenkins runs CI/CD. Clients are mobile, USSD and web
portals.
