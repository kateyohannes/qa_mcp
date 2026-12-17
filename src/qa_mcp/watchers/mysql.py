"""MySQL binlog adapter.

The test bed has no MySQL, so this watcher is not connected to a server.
`push` feeds parsed rows in tests. Live binlog reading stays on the Debezium path.
"""

from datetime import UTC, datetime

from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int


def row_event(
    table: str,
    before: dict[str, object] | None,
    after: dict[str, object] | None,
    seq: int = 0,
) -> ChangeEvent:
    if before is None:
        op = "INSERT"
    elif after is None:
        op = "DELETE"
    else:
        op = "UPDATE"
    return ChangeEvent(
        source="mysql",
        kind="db",
        entity=table,
        op=op,
        before=before,
        after=after,
        ts=datetime.now(UTC),
        seq=seq,
    )


class MysqlBinlogWatcher:
    name = "mysql"

    def __init__(self) -> None:
        self._events: list[ChangeEvent] = []
        self._entities: list[str] = []

    def push(self, event: ChangeEvent) -> None:
        self._events.append(event)

    async def start(self) -> None:
        return None

    async def arm(self, entities: list[str]) -> Cursor:
        self._entities = entities
        return Cursor(watcher=self.name, position={"seq": len(self._events)})

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        start = position_int(cursor.position, "seq")
        names = set(self._entities)
        return [
            event
            for event in self._events[start:]
            if event.entity in names and event.ts <= until
        ]

    async def close(self) -> None:
        return None
