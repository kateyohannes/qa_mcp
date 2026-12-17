# Phase 4 eval

Read from the analysis tools in this session. The demo services propagate `traceparent` but do not export spans, so `trace` is null. Jaeger is still queried.

## payment consumer down

Run `fb06b3e69342428e9a95558b9d0f2963`. One group, 50 scenarios:

`kafka order.created consumed_by payment-svc (50 occurrences)`

Evidence for `ticket_16` / `buy` (status 201):

- unmet: `pg_main payments INSERT`, `kafka order.created consumed_by payment-svc`
- near misses on the orders and seats rows that did match
- payment-svc log: `ERROR BUG_PAYMENT_NO_CONSUME set; not consuming order.created`
- flow: `order.created → payment-svc → payment.completed → order-svc`

Identification: payment-svc is not consuming `order.created`, so the payment row is never written. Correct.

## missing Redis decrement

The bug matrix fails only `redis event:42:available decr`. The service map gives that key pattern to order-svc. Identification: order-svc skipped the cache update. Correct against the injected switch.

## wrong response schema

The bug matrix records a schema failure whose detail names `id`. The buy call is order-svc. Identification: order-svc broke the response contract by renaming `id`. Correct against the injected switch.

## error log storm

The bug matrix fails only `logs order-svc no_match ERROR|panic`. Identification: order-svc logged an error. The service writes `ERROR order <id> trace_id=<id> processed with injected failure`. Correct against the injected switch.
