"""RabbitMQ ack watcher. arm() records queue ack counters; collect() reports increases.

Counters come from the management API. Its URL is the connection's `options.management_url`
(e.g. https://rabbit.internal:15671, credentials in the URL or taken from the AMQP URL); without
it, https://<host>:15671 for amqps:// and http://<host>:15672 for amqp://.
"""

import asyncio
import base64
import json
from datetime import UTC, datetime
from typing import Any
from urllib.error import HTTPError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import Request, urlopen

from qa_mcp.optional import need
from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.health import Health
from qa_mcp.watchers.ring import Ring


class RabbitWatcher:
    name = "rabbit"

    def __init__(
        self, name: str = "rabbit", url: str = "", management_url: str | None = None
    ) -> None:
        self.name = name
        self.url = url
        self.management_url = management_url

    async def start(self) -> None:
        return None

    async def arm(self, entities: list[str]) -> Cursor:
        acks = {queue: await asyncio.to_thread(self._ack, queue) for queue in entities}
        return Cursor(watcher=self.name, position={"acks": acks, "entities": entities})

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        raw = cursor.position.get("acks")
        baseline = raw if isinstance(raw, dict) else {}
        names = cursor.position.get("entities")
        queues = [str(item) for item in names] if isinstance(names, list) else []
        events: list[ChangeEvent] = []
        for queue in queues:
            previous = baseline.get(queue, 0)
            start = int(previous) if isinstance(previous, int) else 0
            current = await asyncio.to_thread(self._ack, queue)
            if current <= start:
                continue
            events.append(
                ChangeEvent(
                    source=self.name,
                    kind="rabbit",
                    entity=queue,
                    op="ack",
                    after={"ack": current},
                    ts=until,
                )
            )
        return events

    async def close(self) -> None:
        return None

    def dead_letter_target(self, queue: str) -> tuple[str, str | None] | None:
        """(exchange, routing key or None) the queue dead-letters to, from its arguments or its
        effective policy. None when it has no dead-letter exchange (or uses the default one,
        which can't be tapped)."""
        info = self._queue_info(queue)
        raw_arguments = info.get("arguments")
        arguments: dict[str, object] = raw_arguments if isinstance(raw_arguments, dict) else {}
        raw_policy = info.get("effective_policy_definition")
        policy: dict[str, object] = raw_policy if isinstance(raw_policy, dict) else {}
        exchange = arguments.get("x-dead-letter-exchange", policy.get("dead-letter-exchange"))
        key = arguments.get("x-dead-letter-routing-key", policy.get("dead-letter-routing-key"))
        if not isinstance(exchange, str) or not exchange:
            return None
        return exchange, key if isinstance(key, str) and key else None

    def _queue_info(self, queue: str) -> dict[str, object]:
        if not self.url:
            return {}
        target, token = management_request(self.url, self.management_url, queue)
        request = Request(target, headers={"Authorization": f"Basic {token}"})
        try:
            with urlopen(request, timeout=2) as response:
                payload = json.loads(response.read().decode())
        except HTTPError as exc:
            if exc.code == 404:
                return {}
            raise
        return payload if isinstance(payload, dict) else {}

    def _ack(self, queue: str) -> int:
        stats = self._queue_info(queue).get("message_stats")
        if not isinstance(stats, dict):
            return 0
        ack = stats.get("ack")
        return int(ack) if isinstance(ack, int) else 0


def management_request(amqp_url: str, management_url: str | None, queue: str) -> tuple[str, str]:
    """(queue URL on the management API, basic-auth token). Vhost and queue are URL-encoded."""
    user, password, host, vhost = _amqp(amqp_url)
    if management_url:
        parts = urlsplit(management_url)
        base = f"{parts.scheme}://{parts.hostname}" + (f":{parts.port}" if parts.port else "")
        base += parts.path.rstrip("/")
        if parts.username:
            user, password = unquote(parts.username), unquote(parts.password or "")
    else:
        secure = urlsplit(amqp_url).scheme == "amqps"
        base = f"https://{host}:15671" if secure else f"http://{host}:15672"
    target = f"{base}/api/queues/{quote(vhost, safe='')}/{quote(queue, safe='')}"
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    return target, token


def _amqp(url: str) -> tuple[str, str, str, str]:
    parsed = urlsplit(url)
    vhost = unquote(parsed.path[1:]) if len(parsed.path) > 1 else "/"
    return (
        unquote(parsed.username or "guest"),
        unquote(parsed.password or "guest"),
        parsed.hostname or "127.0.0.1",
        vhost,
    )


class RabbitTapWatcher:
    """Copies messages from exchanges into one exclusive, auto-delete queue owned by qa-mcp.

    Real consumers keep their own queues and messages, so nothing is taken away from them. Each
    copy becomes an event with the routing key as entity, the JSON body as fields, and the AMQP
    headers plus correlation_id / message_id under raw["headers"] (see CorrelationConfig).
    Bindings use "exchange/routing_key"; topic-exchange wildcards are allowed in the key.
    """

    def __init__(self, name: str = "rabbit", url: str = "") -> None:
        self.name = name
        self.url = url
        self.ring = Ring()
        self.health = Health(f"rabbit-tap:{name}")
        self._connection: Any = None
        self._channel: Any = None
        self._queue: Any = None
        self._bound: set[str] = set()

    async def start(self) -> None:
        if self._connection is not None or not self.url:
            return
        need("aio_pika")
        import aio_pika

        self._connection = await aio_pika.connect_robust(self.url, timeout=5)
        # The robust connection redeclares the tap queue and its bindings after a reconnect,
        # but messages routed while it was gone are not in the (new, exclusive) queue: a gap.
        self._connection.close_callbacks.add(self._closed)
        self._connection.reconnect_callbacks.add(self._reopened)
        self._channel = await self._connection.channel()
        self._queue = await self._channel.declare_queue(
            "", exclusive=True, auto_delete=True, durable=False
        )
        await self._queue.consume(self._on_message, no_ack=True)

    async def arm(self, entities: list[str]) -> Cursor:
        await self.start()
        if self._queue is not None:
            for binding in entities:
                if binding in self._bound:
                    continue
                exchange, _, routing_key = binding.partition("/")
                await self._queue.bind(exchange, routing_key=routing_key)
                self._bound.add(binding)
        return Cursor(watcher=self.name, position={"seq": self.ring.seq, "bindings": entities})

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        start = position_int(cursor.position, "seq")
        return list(self.ring.since(start))

    def accept(
        self,
        exchange: str,
        routing_key: str,
        body: bytes,
        headers: dict[str, Any] | None = None,
    ) -> ChangeEvent:
        try:
            loaded = json.loads(body)
        except ValueError:
            loaded = None
        after: dict[str, object] = (
            {str(k): v for k, v in loaded.items()}
            if isinstance(loaded, dict)
            else {"data": body.decode(errors="replace")[:500]}
        )
        return self.ring.append(
            ChangeEvent(
                source=self.name,
                kind="rabbit",
                entity=routing_key,
                op="publish",
                after=after,
                ts=datetime.now(UTC),
                raw={
                    "exchange": exchange,
                    "routing_key": routing_key,
                    "headers": {str(k): str(v)[:200] for k, v in (headers or {}).items()},
                },
            )
        )

    def _closed(self, *_: Any) -> None:
        if self._connection is not None:
            self.health.down("rabbitmq connection lost")

    def _reopened(self, *_: Any) -> None:
        self.health.up(lost=True)

    async def _on_message(self, message: Any) -> None:
        headers: dict[str, Any] = dict(message.headers or {})
        if message.correlation_id:
            headers["correlation_id"] = message.correlation_id
        if message.message_id:
            headers["message_id"] = message.message_id
        self.accept(str(message.exchange), str(message.routing_key), bytes(message.body), headers)

    async def close(self) -> None:
        connection = self._connection
        self._connection = self._channel = self._queue = None
        self._bound.clear()
        if connection is not None:
            await connection.close()
