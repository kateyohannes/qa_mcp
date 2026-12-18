"""Pydantic models for environments, scenarios, and the service map.

`extra="forbid"` so a typo in YAML fails validation instead of being ignored.
`schema` and `json` are stored as `schema_` and `json_` because those names
collide with BaseModel methods; YAML still uses the short names via aliases.
"""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class Connection(Strict):
    kind: Literal[
        "postgres",
        "mongo",
        "oracle",
        "oracle_poll",
        "mysql",
        "kafka",
        "nats",
        "redis",
        "rabbit",
        "docker",
        "vault",
        "cdc",
    ]
    # May contain secret refs: postgres://{{secret:db_user}}:{{secret:db_pass}}@host/db
    url: str
    read_only: bool = True
    options: dict[str, object] = Field(default_factory=dict)


class LoginCall(Strict):
    call: str
    body: dict[str, object] = Field(default_factory=dict)
    extract: str = "$.access_token"


class SecurityUser(Strict):
    login: LoginCall | None = None
    token: str | None = None


class IdorResource(Strict):
    create: str
    body: dict[str, object] = Field(default_factory=dict)
    id_path: str = "$.id"
    read: str
    update: str | None = None
    delete: str | None = None


class SecurityConfig(Strict):
    users: dict[str, SecurityUser]
    auth_header: str = "Authorization: Bearer {token}"
    idor_resources: list[IdorResource] = Field(default_factory=list)
    mass_assignment_fields: list[str] = Field(default_factory=list)


class Environment(Strict):
    name: str
    base_urls: dict[str, str]
    connections: dict[str, Connection]
    secrets: dict[str, str] = Field(default_factory=dict)
    allow_load: bool = False
    allow_chaos: bool = False
    allow_production_reads: bool = False
    is_production: bool = False
    strict_drift: bool = False
    # When true, side effects match only events carrying this step's trace_id
    # (no fallback to untraced events). Use when every service propagates traceparent.
    strict_correlation: bool = False
    concurrency_per_service: dict[str, int] = Field(default_factory=dict)
    security: SecurityConfig | None = None
    # Service map used by `journey: auto` steps (name or allowed path).
    service_map: str | None = None


class DbExpect(Strict):
    source: str
    table: str
    op: Literal["INSERT", "UPDATE", "DELETE"]
    match: dict[str, object] = Field(default_factory=dict)
    count: int | None = None
    # How long to wait for this row. Default: 2s, or 10s for a cdc (Debezium) source.
    within: str | None = None


class KafkaExpect(Strict):
    topic: str
    consumed_by: str | None = None
    within: str = "5s"
    match: dict[str, object] = Field(default_factory=dict)
    schema_: bool = Field(default=False, alias="schema")
    # Dead-letter topics that must stay free of this message. Default: ["<topic>.dlq"].
    dlq: list[str] | None = None


class RedisExpect(Strict):
    key: str
    op: str


class RabbitExpect(Strict):
    queue: str
    op: Literal["ack"] = "ack"


class NatsExpect(Strict):
    subject: str
    stream: str | None = None
    consumed_by: str | None = None
    within: str = "5s"
    match: dict[str, object] = Field(default_factory=dict)


class LogExpect(Strict):
    container: str
    no_match: str | None = None
    match: str | None = None


class Expect(Strict):
    status: int | list[int] | None = None
    schema_: bool = Field(default=False, alias="schema")
    json_: dict[str, object] = Field(default_factory=dict, alias="json")
    max_ms: int | None = None
    db: list[DbExpect] = Field(default_factory=list)
    kafka: list[KafkaExpect] = Field(default_factory=list)
    redis: list[RedisExpect] = Field(default_factory=list)
    rabbit: list[RabbitExpect] = Field(default_factory=list)
    nats: list[NatsExpect] = Field(default_factory=list)
    logs: list[LogExpect] = Field(default_factory=list)


def _empty_expect() -> Expect:
    return Expect()


class Step(Strict):
    name: str
    call: str
    service: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)
    body: object | None = None
    extract: dict[str, str] = Field(default_factory=dict)
    expect: Expect = Field(default_factory=_empty_expect)
    # Phase 9: follow routes → writes/publishes → consumers → ... from the service map.
    journey: Literal["off", "auto"] = "off"
    journey_depth: int = Field(default=5, ge=1, le=20)
    # Service map to plan from (name or allowed path). Default: the environment's, else
    # examples/service-map.yaml.
    journey_map: str | None = None
    # Per-hop `within` overrides, keyed by hop label ("notification-svc consumes order.created").
    journey_overrides: dict[str, str] = Field(default_factory=dict)


class ChaosHook(Strict):
    at_step: str
    container: str
    action: Literal["stop", "pause", "restart", "network_delay"]
    duration: str = "5s"
    approved_by: str = ""


class Scenario(Strict):
    scenario: str
    tags: list[str] = Field(default_factory=list)
    vars: dict[str, object] = Field(default_factory=dict)
    steps: list[Step]
    teardown: list[Step] = Field(default_factory=list)
    continue_on_failure: bool = False
    chaos: ChaosHook | None = None


class WriteSpec(Strict):
    """A row this route or consumer must write. `key` finds the row; `check` verifies it.

    Expressions: `$.request.*`, `$.response.*`, `$.event.*` (the consumed message),
    `{{ var }}` (scenario context), or a literal.
    """

    source: str
    table: str
    op: Literal["INSERT", "UPDATE", "DELETE"] = "INSERT"
    key: dict[str, str] = Field(default_factory=dict)
    check: dict[str, object] = Field(default_factory=dict)
    count: int | None = None
    within: str = "10s"


class PublishSpec(Strict):
    """A message this route or consumer must publish."""

    topic: str
    key: dict[str, str] = Field(default_factory=dict)
    check: dict[str, object] = Field(default_factory=dict)
    within: str = "10s"


class RouteSpec(Strict):
    writes: list[WriteSpec] = Field(default_factory=list)
    publishes: list[PublishSpec] = Field(default_factory=list)


class ConsumeSpec(Strict):
    """What a service does when it consumes a topic. `group` must commit past the message."""

    group: str
    within: str = "15s"
    writes: list[WriteSpec] = Field(default_factory=list)
    publishes: list[PublishSpec] = Field(default_factory=list)
    optional: bool = False
    when: dict[str, object] = Field(default_factory=dict)


class ServiceEntry(Strict):
    repo: str | None = None
    paths: list[str] = Field(default_factory=list)
    last_analyzed_sha: str | None = None
    depends_on: list[str] = Field(default_factory=list)
    openapi: str | None = None
    asyncapi: str | None = None
    container: str | None = None
    db: dict[str, object] = Field(default_factory=dict)
    publishes: list[str] = Field(default_factory=list)
    consumes: list[str] = Field(default_factory=list)
    cache: list[str] = Field(default_factory=list)
    secrets: dict[str, str] = Field(default_factory=dict)
    # Phase 9 (schema_version 2): "POST /orders" -> what the route writes and publishes.
    routes: dict[str, RouteSpec] = Field(default_factory=dict)
    # Phase 9: topic -> what this service does when it consumes it.
    on_consume: dict[str, ConsumeSpec] = Field(default_factory=dict)


class RepoRef(Strict):
    url: str
    local_path: str


class LibraryEntry(Strict):
    repo: str | None = None
    paths: list[str] = Field(default_factory=list)


class ServiceMap(Strict):
    schema_version: int = 1
    repos: dict[str, RepoRef] = Field(default_factory=dict)
    services: dict[str, ServiceEntry]
    libraries: dict[str, LibraryEntry] = Field(default_factory=dict)
    external_topics: list[str] = Field(default_factory=list)
    flows: list[str] = Field(default_factory=list)
