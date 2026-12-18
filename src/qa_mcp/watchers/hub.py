"""One long-lived watcher per connection. Scenarios arm and collect; they do not reconnect."""

import asyncio
import logging
import re
from typing import Any
from urllib.parse import unquote, urlsplit

from qa_mcp.config.models import Connection, Environment
from qa_mcp.secrets.redact import REDACTOR
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.watchers.base import Cursor
from qa_mcp.watchers.cdc import CdcWatcher
from qa_mcp.watchers.kafka import KafkaWatcher
from qa_mcp.watchers.mongo import MongoWatcher
from qa_mcp.watchers.mysql import MysqlBinlogWatcher
from qa_mcp.watchers.nats import NatsWatcher
from qa_mcp.watchers.oracle import OracleWatcher
from qa_mcp.watchers.postgres import PostgresWatcher
from qa_mcp.watchers.rabbit import RabbitTapWatcher, RabbitWatcher
from qa_mcp.watchers.redis import RedisWatcher

log = logging.getLogger("qa_mcp.watchers")

_SECRET = re.compile(r"\{\{\s*secret:([^}]+)\}\}")


class Hub:
    def __init__(self) -> None:
        self.postgres: dict[str, PostgresWatcher] = {}
        self.mongo: dict[str, MongoWatcher] = {}
        self.kafka: dict[str, KafkaWatcher] = {}
        self.redis: dict[str, RedisWatcher] = {}
        self.mysql: dict[str, MysqlBinlogWatcher] = {}
        self.oracle: dict[str, OracleWatcher] = {}
        self.nats: dict[str, NatsWatcher] = {}
        self.rabbit: dict[str, RabbitWatcher] = {}
        self.cdc: dict[str, CdcWatcher] = {}
        self.rabbit_tap: dict[str, RabbitTapWatcher] = {}
        self._open = asyncio.Lock()

    async def open_postgres(
        self,
        name: str,
        environment: Environment,
        resolver: SecretResolver,
        database: str | None = None,
    ) -> PostgresWatcher:
        async with self._open:
            return await self._open_postgres(name, environment, resolver, database)

    async def _open_postgres(
        self,
        name: str,
        environment: Environment,
        resolver: SecretResolver,
        database: str | None = None,
    ) -> PostgresWatcher:
        key = source_name(name, database)
        watcher = self.postgres.get(key)
        if watcher is None:
            connection = _connection(environment, name)
            url = reveal(connection.url, environment, resolver)
            if database:
                url = with_database(url, database)
            watcher = PostgresWatcher(key, url, install_triggers=not connection.read_only)
            self.postgres[key] = watcher
        return watcher

    async def open_mongo(
        self, name: str, environment: Environment, resolver: SecretResolver
    ) -> MongoWatcher:
        async with self._open:
            return await self._open_mongo(name, environment, resolver)

    async def _open_mongo(
        self, name: str, environment: Environment, resolver: SecretResolver
    ) -> MongoWatcher:
        watcher = self.mongo.get(name)
        if watcher is None:
            connection = _connection(environment, name)
            url = reveal(connection.url, environment, resolver)
            database = urlsplit(url).path.strip("/") or "audit"
            watcher = MongoWatcher(name, url, database)
            self.mongo[name] = watcher
        return watcher

    async def open_kafka(self, environment: Environment, resolver: SecretResolver) -> KafkaWatcher:
        async with self._open:
            return await self._open_kafka(environment, resolver)

    async def _open_kafka(self, environment: Environment, resolver: SecretResolver) -> KafkaWatcher:
        name, connection = _one(environment, "kafka")
        watcher = self.kafka.get(name)
        if watcher is None:
            url = reveal(connection.url, environment, resolver)
            brokers = url.removeprefix("kafka://")
            watcher = KafkaWatcher(name, brokers)
            self.kafka[name] = watcher
        return watcher

    async def open_redis(
        self, environment: Environment, resolver: SecretResolver, name: str | None = None
    ) -> RedisWatcher:
        async with self._open:
            return await self._open_redis(environment, resolver, name)

    async def _open_redis(
        self, environment: Environment, resolver: SecretResolver, name: str | None = None
    ) -> RedisWatcher:
        if name is None:
            name, connection = _one(environment, "redis")
        else:
            connection = _connection(environment, name)
            if connection.kind != "redis":
                raise KeyError(f"connection {name!r} is {connection.kind}, not redis")
        watcher = self.redis.get(name)
        if watcher is None:
            watcher = RedisWatcher(name, reveal(connection.url, environment, resolver))
            self.redis[name] = watcher
        return watcher

    async def open_mysql(
        self, name: str, environment: Environment, resolver: SecretResolver
    ) -> MysqlBinlogWatcher:
        async with self._open:
            watcher = self.mysql.get(name)
            if watcher is None:
                connection = _connection(environment, name)
                watcher = MysqlBinlogWatcher(name, reveal(connection.url, environment, resolver))
                self.mysql[name] = watcher
            return watcher

    async def open_oracle(
        self, name: str, environment: Environment, resolver: SecretResolver
    ) -> OracleWatcher:
        async with self._open:
            watcher = self.oracle.get(name)
            if watcher is None:
                connection = _connection(environment, name)
                watcher = OracleWatcher(name, reveal(connection.url, environment, resolver))
                self.oracle[name] = watcher
            return watcher

    async def open_rabbit(
        self, environment: Environment, resolver: SecretResolver
    ) -> RabbitWatcher:
        async with self._open:
            name, connection = _one(environment, "rabbit")
            watcher = self.rabbit.get(name)
            if watcher is None:
                management = connection.options.get("management_url")
                watcher = RabbitWatcher(
                    name,
                    reveal(connection.url, environment, resolver),
                    reveal(management, environment, resolver)
                    if isinstance(management, str)
                    else None,
                )
                self.rabbit[name] = watcher
            return watcher

    async def open_rabbit_tap(
        self, environment: Environment, resolver: SecretResolver
    ) -> RabbitTapWatcher:
        async with self._open:
            name, connection = _one(environment, "rabbit")
            watcher = self.rabbit_tap.get(name)
            if watcher is None:
                watcher = RabbitTapWatcher(name, reveal(connection.url, environment, resolver))
                self.rabbit_tap[name] = watcher
            return watcher

    async def open_cdc(
        self, name: str, environment: Environment, resolver: SecretResolver
    ) -> CdcWatcher:
        async with self._open:
            watcher = self.cdc.get(name)
            if watcher is None:
                connection = _connection(environment, name)
                options = connection.options
                prefix = str(options.get("topic_prefix") or "cdc")
                column = options.get("trace_column")
                watcher = CdcWatcher(
                    name,
                    reveal(connection.url, environment, resolver),
                    prefix=prefix,
                    trace_column=str(column) if isinstance(column, str) else None,
                    default_schema=str(options.get("default_schema") or "public"),
                    table_case=str(options.get("table_case") or "as_is"),
                )
                self.cdc[name] = watcher
            return watcher

    async def open_nats(self, environment: Environment, resolver: SecretResolver) -> NatsWatcher:
        async with self._open:
            name, connection = _one(environment, "nats")
            watcher = self.nats.get(name)
            if watcher is None:
                watcher = NatsWatcher(name, reveal(connection.url, environment, resolver))
                self.nats[name] = watcher
            return watcher

    def cursors(self) -> list[Cursor]:
        return []

    def opened(self) -> list[tuple[str, Any]]:
        groups: dict[str, dict[str, Any]] = {
            "postgres": dict(self.postgres),
            "mongo": dict(self.mongo),
            "kafka": dict(self.kafka),
            "redis": dict(self.redis),
            "mysql": dict(self.mysql),
            "oracle": dict(self.oracle),
            "nats": dict(self.nats),
            "rabbit": dict(self.rabbit),
            "cdc": dict(self.cdc),
            "rabbit_tap": dict(self.rabbit_tap),
        }
        return [
            (f"{kind}:{key}", watcher)
            for kind, items in groups.items()
            for key, watcher in items.items()
        ]

    def health(self) -> dict[str, dict[str, Any]]:
        """State of every opened watcher (`running`/`reconnecting`), errors, gaps, buffer use."""
        report: dict[str, dict[str, Any]] = {}
        for label, watcher in self.opened():
            health = getattr(watcher, "health", None)
            entry: dict[str, Any] = (
                health.snapshot() if health is not None else {"state": "running"}
            )
            ring = getattr(watcher, "ring", None)
            if ring is not None:
                entry["buffered"] = len(ring)
                entry["buffer_size"] = ring.maxlen
                entry["dropped"] = ring.dropped
            missing = getattr(watcher, "missing_topics", None)
            if callable(missing) and missing():
                # Armed but not on the cluster (never auto-created): a wrong dead-letter name
                # or topic shows up here instead of as a silent pass.
                entry["topics_not_found"] = sorted(missing())
            report[label] = entry
        return report

    async def close(self) -> None:
        opened: list[Any] = [
            *self.postgres.values(),
            *self.mongo.values(),
            *self.kafka.values(),
            *self.redis.values(),
            *self.mysql.values(),
            *self.oracle.values(),
            *self.nats.values(),
            *self.rabbit.values(),
            *self.cdc.values(),
            *self.rabbit_tap.values(),
        ]
        for watcher in opened:
            try:
                await watcher.close()
            except Exception as exc:  # keep closing the rest
                log.warning("closing watcher %s failed: %s", getattr(watcher, "name", "?"), exc)
        self.postgres.clear()
        self.mongo.clear()
        self.kafka.clear()
        self.redis.clear()
        self.mysql.clear()
        self.oracle.clear()
        self.nats.clear()
        self.rabbit.clear()
        self.cdc.clear()
        self.rabbit_tap.clear()


def reveal(url: str, environment: Environment, resolver: SecretResolver) -> str:
    def replace(match: re.Match[str]) -> str:
        alias = match.group(1).strip()
        try:
            ref = environment.secrets[alias]
        except KeyError as exc:
            raise KeyError(f"secret {alias!r} is not on environment {environment.name}") from exc
        return resolver.resolve(ref)

    rendered = _SECRET.sub(replace, url)
    password = urlsplit(rendered).password
    if password:
        REDACTOR.register(unquote(password))
    return rendered


def source_name(name: str, database: str | None) -> str:
    """Events from another database on the same server are sourced `<connection>/<database>`."""
    return f"{name}/{database}" if database else name


def with_database(url: str, database: str) -> str:
    from urllib.parse import urlunsplit

    if not re.fullmatch(r"[A-Za-z0-9_$-]{1,63}", database):
        raise ValueError(f"invalid database name {database!r}")
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, parts.netloc, "/" + database, parts.query, parts.fragment))


def _connection(environment: Environment, name: str) -> Connection:
    try:
        return environment.connections[name]
    except KeyError as exc:
        raise KeyError(f"environment {environment.name!r} has no connection {name!r}") from exc


def _one(environment: Environment, kind: str) -> tuple[str, Connection]:
    found = [(name, item) for name, item in environment.connections.items() if item.kind == kind]
    if len(found) != 1:
        raise KeyError(f"environment {environment.name!r} needs exactly one {kind} connection")
    return found[0]


_hub: Hub | None = None


def get_hub() -> Hub:
    global _hub
    if _hub is None:
        _hub = Hub()
    return _hub


async def close_hub() -> None:
    global _hub
    if _hub is not None:
        await _hub.close()
        _hub = None
