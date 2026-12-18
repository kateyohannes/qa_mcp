"""RabbitMQ ack watcher. arm() records queue ack counters; collect() reports increases."""

import asyncio
import base64
import json
from datetime import datetime
from urllib.error import HTTPError
from urllib.parse import unquote, urlsplit
from urllib.request import Request, urlopen

from qa_mcp.watchers.base import ChangeEvent, Cursor


class RabbitWatcher:
    name = "rabbit"

    def __init__(self, name: str = "rabbit", url: str = "") -> None:
        self.name = name
        self.url = url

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

    def _ack(self, queue: str) -> int:
        if not self.url:
            return 0
        user, password, host, vhost = _amqp(self.url)
        target = f"http://{host}:15672/api/queues/{vhost}/{queue}"
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        request = Request(target, headers={"Authorization": f"Basic {token}"})
        try:
            with urlopen(request, timeout=2) as response:
                payload = json.loads(response.read().decode())
        except HTTPError as exc:
            if exc.code == 404:
                return 0
            raise
        if not isinstance(payload, dict):
            return 0
        stats = payload.get("message_stats")
        if not isinstance(stats, dict):
            return 0
        ack = stats.get("ack")
        return int(ack) if isinstance(ack, int) else 0


def _amqp(url: str) -> tuple[str, str, str, str]:
    parsed = urlsplit(url)
    vhost = parsed.path.strip("/") or "%2F"
    return (
        unquote(parsed.username or "guest"),
        unquote(parsed.password or "guest"),
        parsed.hostname or "127.0.0.1",
        vhost,
    )
