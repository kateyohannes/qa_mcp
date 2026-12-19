"""Pydantic models for environments, scenarios, and the service map.

`extra="forbid"` so a typo in YAML fails validation instead of being ignored.
`schema` and `json` are stored as `schema_` and `json_` because those names
collide with BaseModel methods; YAML still uses the short names via aliases.
"""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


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
        "http",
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


class CorrelationConfig(Strict):
    """How a test request is tied to the rows and messages it causes.

    Every step sends W3C `traceparent`. `request_header` adds another header carrying the same
    id (e.g. `X-Correlation-Id`). Watchers then read the id from these message headers, message
    payload fields, and row columns, in that order, when an event has no trace yet.
    """

    request_header: str = "traceparent"
    message_headers: list[str] = Field(default_factory=lambda: ["traceparent"])
    message_fields: list[str] = Field(default_factory=list)
    db_columns: list[str] = Field(default_factory=lambda: ["trace_id"])


def _default_correlation() -> CorrelationConfig:
    return CorrelationConfig()


class Environment(Strict):
    name: str
    project: str = ""
    strict_evidence: bool = False
    spec_sources: dict[str, str] = Field(default_factory=dict)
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
    correlation: CorrelationConfig = Field(default_factory=_default_correlation)
    concurrency_per_service: dict[str, int] = Field(default_factory=dict)
    security: SecurityConfig | None = None
    # Service map used by `journey: auto` steps (name or allowed path).
    service_map: str | None = None
    # Kafka dead-letter topic checked when an expectation has no `dlq:`; `{topic}` is the
    # topic. Spring Kafka's default is "{topic}.DLT". A topic that doesn't exist is never created.
    kafka_dlq: str = "{topic}.dlq"
    # Repository of the code under test, for the `git_sha` a run records. Default: the repo
    # that holds the suite or load scenario.
    git_repo: str | None = None
    # Timeouts for each HTTP request a step sends (whole request, and connecting).
    http_timeout_s: float = Field(default=30.0, gt=0)
    http_connect_timeout_s: float = Field(default=5.0, gt=0)
    # Multiplies every side-effect wait (`within`, defaults and explicit values) for slow
    # environments: 2.0 on a shared staging cluster doubles them all.
    within_scale: float = Field(default=1.0, gt=0, le=20)

    @model_validator(mode="after")
    def _dlq_template(self) -> "Environment":
        if "{topic}" not in self.kafka_dlq:
            raise ValueError("kafka_dlq must contain {topic}, e.g. '{topic}.DLT'")
        return self


class DbExpect(Strict):
    source: str
    # Another database on the same Postgres server as `source` (one watcher per database).
    database: str | None = None
    table: str
    op: Literal["INSERT", "UPDATE", "DELETE"]
    match: dict[str, object] = Field(default_factory=dict)
    count: int | None = Field(default=None, ge=0)
    delta: dict[str, int | float] = Field(default_factory=dict)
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
    """A Redis change. `key` may be a glob (`cart:*`). `field` reads a hash field; `value`
    is the expected value afterwards (of the key, or of `field`); `ttl_min`/`ttl_max` bound
    the remaining TTL in seconds. `connection` picks one of several Redis connections."""

    key: str
    op: str
    connection: str | None = None
    field: str | None = None
    value: object | None = None
    ttl_min: int | None = None
    ttl_max: int | None = None

    def needs_state(self) -> bool:
        return (
            self.field is not None
            or self.value is not None
            or self.ttl_min is not None
            or self.ttl_max is not None
        )


Broker = Literal["kafka", "nats", "rabbit"]


class RabbitExpect(Strict):
    """`ack`: the queue's ack counter rose (queue-level, not message-specific).
    `publish`: a message with this routing key reached `exchange` (read through a tap queue,
    so the body, headers and correlation id can be matched)."""

    queue: str | None = None
    op: Literal["ack", "publish"] = "ack"
    exchange: str | None = None
    routing_key: str | None = None
    match: dict[str, object] = Field(default_factory=dict)
    within: str = "12s"
    # Dead-letter destinations as "exchange/routing_key" (publish only).
    dlq: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _shape(self) -> "RabbitExpect":
        if self.op == "ack" and not self.queue:
            raise ValueError("rabbit ack needs `queue`")
        if self.op == "publish" and (not self.exchange or self.routing_key is None):
            raise ValueError("rabbit publish needs `exchange` and `routing_key`")
        return self


class NatsExpect(Strict):
    subject: str
    stream: str | None = None
    consumed_by: str | None = None
    within: str = "5s"
    match: dict[str, object] = Field(default_factory=dict)
    # Dead-letter subjects that must not receive a copy of this message.
    dlq: list[str] = Field(default_factory=list)


class HttpProbe(Strict):
    method: str = "GET"
    path: str
    headers: dict[str, str] = Field(default_factory=dict)
    body: object | None = None


class ProbeExpect(Strict):
    """Poll a store that has no watcher until it shows the expected state.

    `http`: request against an `http` connection (Elasticsearch, ClickHouse HTTP, S3/MinIO,
    any REST API); `expect` maps JSONPath → value, `status` checks the status code.
    `sql`: a read-only SELECT on a postgres/mysql/oracle connection with named `params`
    (rendered from scenario vars; placeholders `%(name)s` for postgres/mysql, `:name` for
    oracle); `expect` maps column → value on the first row, `rows` checks the row count.
    Templates go in params, never in the SQL text. Headers for `http` connections come from
    `options.headers` (secret refs allowed: `{{secret:alias}}`).
    """

    name: str
    stage: Literal["business", "final"] = "final"
    connection: str
    http: HttpProbe | None = None
    sql: str | None = None
    params: dict[str, object] = Field(default_factory=dict)
    expect: dict[str, object] = Field(default_factory=dict)
    status: int | None = None
    rows: int | None = Field(default=None, ge=0, le=100)
    within: str = "10s"

    @model_validator(mode="after")
    def _one_kind(self) -> "ProbeExpect":
        if (self.http is None) == (self.sql is None):
            raise ValueError("a probe needs exactly one of `http` or `sql`")
        if self.sql is not None and not self.sql.lstrip().lower().startswith(("select", "with")):
            raise ValueError("sql probes are read-only: start with SELECT or WITH")
        return self


class LogExpect(Strict):
    container: str
    no_match: str | None = None
    match: str | None = None


class Expect(Strict):
    required_stages: list[Literal["api", "database", "publish", "consume", "business", "final"]] = (
        Field(default_factory=list)
    )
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
    probe: list[ProbeExpect] = Field(default_factory=list)


class ReceiveSpec(Strict):
    """What a WebSocket / SSE / TCP step must receive: at least `count` messages matching
    `match` (JSONPath → value) within `within`. TCP messages are split on `delimiter`."""

    count: int = Field(default=1, ge=0)
    within: str = "5s"
    match: dict[str, object] = Field(default_factory=dict)
    delimiter: str = "\n"


class CaptureCode(Strict):
    """Read a one-time code (OTP, magic-link token) that this step causes to be sent, from a
    **test** mail or SMS catcher with an HTTP API (Mailpit, MailHog, an SMS sink) behind an
    `http` connection. The first `regex` group found in the response that wasn't there before
    the step becomes `{{ var }}` for later steps. Refused on production environments: this
    reads a test sink, never a real inbox.
    """

    connection: str
    path: str
    regex: str = r"\b(\d{4,8})\b"
    var: str = "code"
    within: str = "30s"


def _empty_expect() -> Expect:
    return Expect()


class Step(Strict):
    name: str
    observe_only: bool = False
    call: str
    service: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)
    body: object | None = None
    extract: dict[str, str] = Field(default_factory=dict)
    expect: Expect = Field(default_factory=_empty_expect)
    # Transport. `ws` and `sse` use the service base URL (http→ws); `tcp` needs a
    # `tcp://host:port` base URL. The call's path is used, and its method is ignored for ws/tcp.
    protocol: Literal["http", "ws", "sse", "tcp"] = "http"
    # Messages to send after connecting (ws/tcp). Dicts and lists are sent as JSON.
    send: list[object] = Field(default_factory=list)
    receive: ReceiveSpec | None = None
    capture_code: CaptureCode | None = None
    # Phase 9: follow routes → writes/publishes → consumers → ... from the service map.
    journey: Literal["off", "auto"] = "off"
    journey_depth: int = Field(default=5, ge=1, le=50)
    # Service map to plan from (name or allowed path). Default: the environment's, else
    # examples/service-map.yaml.
    journey_map: str | None = None
    # Per-hop `within` overrides, keyed by hop label ("notification-svc consumes order.created").
    journey_overrides: dict[str, str] = Field(default_factory=dict)
    # Overall time limit for the whole journey. `auto`: the slowest chain of hop `within`s
    # in the plan plus 30s (at least 60s), bounded by QA_MCP_JOURNEY_MAX_CAP. Hops still
    # waiting at the limit are `still_running`; hops after them never started (`skipped`).
    journey_cap: str = "auto"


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
    database: str | None = None
    table: str
    op: Literal["INSERT", "UPDATE", "DELETE"] = "INSERT"
    key: dict[str, str] = Field(default_factory=dict)
    check: dict[str, object] = Field(default_factory=dict)
    count: int | None = None
    within: str = "10s"


class PublishSpec(Strict):
    """A message this route or consumer must publish.

    `topic` is the Kafka topic, the NATS subject, or the RabbitMQ routing key (with `exchange`).
    """

    broker: Broker = "kafka"
    topic: str
    exchange: str | None = None
    stream: str | None = None
    key: dict[str, str] = Field(default_factory=dict)
    check: dict[str, object] = Field(default_factory=dict)
    within: str = "10s"


class RouteSpec(Strict):
    writes: list[WriteSpec] = Field(default_factory=list)
    publishes: list[PublishSpec] = Field(default_factory=list)


class ConsumeSpec(Strict):
    """What a service does when it consumes a topic.

    `group` is the Kafka consumer group, the NATS JetStream durable, or the RabbitMQ queue.
    `dlq` lists dead-letter destinations (Kafka topics, NATS subjects, or RabbitMQ
    "exchange/routing_key"); default: `<topic>.dlq` on Kafka, none elsewhere.
    """

    group: str
    dlq: list[str] | None = None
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
