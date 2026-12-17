"""JetStream helpers. A scenario that does not mention NATS never opens a connection."""

from datetime import datetime


def jetstream_consumed(ack_floor: int, seq: int) -> bool:
    """A durable consumer has passed a message once its ack floor reaches that sequence."""
    return ack_floor >= seq


class NatsWatcher:
    """Present so the hub can grow a real consumer later. Collect stays empty until then."""

    def __init__(self, name: str, url: str) -> None:
        self.name = name
        self.url = url

    async def start(self) -> None:
        return None

    async def arm(self, entities: list[str]) -> dict[str, object]:
        del entities
        return {"watcher": self.name, "position": {"seq": 0}}

    async def collect(self, cursor: dict[str, object], until: datetime) -> list[object]:
        del cursor, until
        return []

    async def close(self) -> None:
        return None
