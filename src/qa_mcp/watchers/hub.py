"""One long-lived watcher per connection. Scenarios arm and collect; they do not reconnect."""

import asyncio
import hashlib
import json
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


def _identity(environment: Environment, name: str, url: str, *extra: str) -> str:
    connection = environment.connections[name]
    data = json.dumps(
        [
            environment.project,
            environment.name,
            environment.base_urls,
            connection.kind,
            connection.options,
            url,
            *extra,
        ],
        sort_keys=True,
        default=str,
    )
    return f"{name}@{hashlib.sha256(data.encode()).hexdigest()[:24]}"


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
        source = source_name(name, database)
        connection = _connection(environment, name)
        url = reveal(connection.url, environment, resolver)
        if database:
            url = with_database(url, database)
        key = _identity(environment, name, url, source)
        watcher = self.postgres.get(key)
        if watcher is None:
            watcher = PostgresWatcher(source, url, install_triggers=not connection.read_only)
            if slot := connection.options.get("slot"):
                watcher.slot = str(slot)
            self.postgres[key] = watcher
        if connection.read_only:
            await watcher.disarm()
        else:
            await watcher.allow_triggers()
        return watcher

    async def open_mongo(
        self, name: str, environment: Environment, resolver: SecretResolver
    ) -> MongoWatcher:
        async with self._open:
            return await self._open_mongo(name, environment, resolver)

    async def _open_mongo(
        self, name: str, environment: Environment, resolver: SecretResolver
    ) -> MongoWatcher:
        url = reveal(_connection(environment, name).url, environment, resolver)
        key = _identity(environment, name, url)
        watcher = self.mongo.get(key)
        if watcher is None:
            database = urlsplit(url).path.strip("/") or "audit"
            watcher = MongoWatcher(name, url, database)
            self.mongo[key] = watcher
        return watcher

    async def open_kafka(self, environment: Environment, resolver: SecretResolver) -> KafkaWatcher:
        async with self._open:
            return await self._open_kafka(environment, resolver)

    async def _open_kafka(self, environment: Environment, resolver: SecretResolver) -> KafkaWatcher:
        name, connection = _one(environment, "kafka")
        url = reveal(connection.url, environment, resolver)
        key = _identity(environment, name, url)
        watcher = self.kafka.get(key)
        if watcher is None:
            brokers = url.removeprefix("kafka://")
            watcher = KafkaWatcher(name, brokers)
            self.kafka[key] = watcher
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
        url = reveal(connection.url, environment, resolver)
        key = _identity(environment, name, url)
        watcher = self.redis.get(key)
        if watcher is None:
            watcher = RedisWatcher(name, url)
            self.redis[key] = watcher
        return watcher

    async def open_mysql(
        self, name: str, environment: Environment, resolver: SecretResolver
    ) -> MysqlBinlogWatcher:
        async with self._open:
            url = reveal(_connection(environment, name).url, environment, resolver)
            key = _identity(environment, name, url)
            watcher = self.mysql.get(key)
            if watcher is None:
                watcher = MysqlBinlogWatcher(name, url)
                self.mysql[key] = watcher
            return watcher

    async def open_oracle(
        self, name: str, environment: Environment, resolver: SecretResolver
    ) -> OracleWatcher:
        async with self._open:
            url = reveal(_connection(environment, name).url, environment, resolver)
            key = _identity(environment, name, url)
            watcher = self.oracle.get(key)
            if watcher is None:
                watcher = OracleWatcher(name, url)
                self.oracle[key] = watcher
            return watcher

    async def open_rabbit(
        self, environment: Environment, resolver: SecretResolver
    ) -> RabbitWatcher:
        async with self._open:
            name, connection = _one(environment, "rabbit")
            url = reveal(connection.url, environment, resolver)
            management = connection.options.get("management_url")
            api = reveal(management, environment, resolver) if isinstance(management, str) else None
            key = _identity(environment, name, url, api or "")
            watcher = self.rabbit.get(key)
            if watcher is None:
                watcher = RabbitWatcher(name, url, api)
                self.rabbit[key] = watcher
            return watcher

    async def open_rabbit_tap(
        self, environment: Environment, resolver: SecretResolver
    ) -> RabbitTapWatcher:
        async with self._open:
            name, connection = _one(environment, "rabbit")
            url = reveal(connection.url, environment, resolver)
            key = _identity(environment, name, url)
            watcher = self.rabbit_tap.get(key)
            if watcher is None:
                watcher = RabbitTapWatcher(name, url)
                self.rabbit_tap[key] = watcher
            return watcher

    async def open_cdc(
        self, name: str, environment: Environment, resolver: SecretResolver
    ) -> CdcWatcher:
        async with self._open:
            connection = _connection(environment, name)
            url = reveal(connection.url, environment, resolver)
            key = _identity(environment, name, url)
            watcher = self.cdc.get(key)
            if watcher is None:
                options = connection.options
                prefix = str(options.get("topic_prefix") or "cdc")
                column = options.get("trace_column")
                watcher = CdcWatcher(
                    name,
                    url,
                    prefix=prefix,
                    trace_column=str(column) if isinstance(column, str) else None,
                    default_schema=str(options.get("default_schema") or "public"),
                    table_case=str(options.get("table_case") or "as_is"),
                )
                self.cdc[key] = watcher
            return watcher

    async def open_nats(self, environment: Environment, resolver: SecretResolver) -> NatsWatcher:
        async with self._open:
            name, connection = _one(environment, "nats")
            url = reveal(connection.url, environment, resolver)
            key = _identity(environment, name, url)
            watcher = self.nats.get(key)
            if watcher is None:
                watcher = NatsWatcher(name, url)
                self.nats[key] = watcher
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
