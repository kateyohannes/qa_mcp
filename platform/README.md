# Edunex

A school platform: one public API on port 8080, eight services behind it, and a gateway that checks the session before it forwards the call. The shop stack in `testbed/` is still the QA fixture. This is a separate system.

| Service | Owns |
|---|---|
| identity | users, roles, sessions, password changes |
| organization | the school and its branches |
| people | students, guardians, teachers |
| academics | years, grades, classes, subjects |
| assessment | attendance and marks |
| billing | fees, invoices, payments (amounts in cents) |
| messaging | messages to families |
| audit | the change log the other services write |

Postgres is on `127.0.0.1:54321` and the API is on `http://127.0.0.1:8081`. Those ports stay off the Edunex app already running on 54320 and 8080.

## Run

```bash
cd platform
docker compose up --build
```

OpenAPI for the edge is `http://127.0.0.1:8081/openapi.json` (the routes the gateway itself exposes). Each service also publishes its own OpenAPI inside the network.

A local owner is seeded on first start:

- login: `almaz`
- password: `mrgj-nkfh-742j`

Sign in:

```bash
curl -c /tmp/edunex.ck -X POST http://127.0.0.1:8081/api/v1/session \
  -H 'content-type: application/json' \
  -d '{"login":"almaz","password":"mrgj-nkfh-742j"}'
```

The response also includes a bearer token. Later calls take the `edunex_session` cookie or `Authorization: Bearer`. Sign-out revokes the session, so the token stops working. A new password must be at least 12 characters and contain upper case, lower case, and a digit.

Services do not trust a caller that bypasses the gateway. The gateway looks the session up in identity and passes the user id and roles on an internal header.
