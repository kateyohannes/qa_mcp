"""Turn a route in the service map into an ordered list of hops. Pure: no I/O.

route writes / publishes  →  each consumer of each published topic  →  its writes / publishes → …
"""

import re
from typing import Literal

from pydantic import BaseModel, Field

from qa_mcp.config.models import ConsumeSpec, PublishSpec, ServiceMap, WriteSpec

HopKind = Literal["db", "publish", "consume"]


class Hop(BaseModel):
    id: str
    parent: str | None = None
    kind: HopKind
    service: str
    label: str
    depth: int
    write: WriteSpec | None = None
    publish: PublishSpec | None = None
    consume: ConsumeSpec | None = None
    topic: str | None = None
    broker: str = "kafka"
    exchange: str | None = None
    stream: str | None = None


class Plan(BaseModel):
    service: str
    route: str
    hops: list[Hop] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)


_PARAM = re.compile(r"^\{[^}]*\}$|^\{\{.*\}\}$")


def match_route(routes: list[str], call: str) -> str | None:
    """Find the map route for a step call. `{id}` in the map and `{{ var }}` in the call
    match any single path segment."""
    method, _, path = call.strip().partition(" ")
    wanted = [segment for segment in path.split("?")[0].strip("/").split("/")]
    for route in routes:
        route_method, _, route_path = route.strip().partition(" ")
        if route_method.upper() != method.upper():
            continue
        have = route_path.strip("/").split("/")
        if len(have) != len(wanted):
            continue
        if all(
            a == b or _PARAM.match(a) or _PARAM.match(b) for a, b in zip(have, wanted, strict=True)
        ):
            return route
    return None


def plan(service_map: ServiceMap, service: str, call: str, depth: int = 5) -> Plan:
    entry = service_map.services.get(service)
    if entry is None:
        raise ValueError(f"service {service!r} is not on the service map")
    route = match_route(list(entry.routes), call)
    if route is None:
        raise ValueError(
            f"{service} has no route for {call!r} on the service map "
            f"(known: {', '.join(entry.routes) or 'none'})"
        )
    result = Plan(service=service, route=route)
    counter = 0

    def add(**fields: object) -> Hop:
        nonlocal counter
        counter += 1
        hop = Hop.model_validate({"id": f"h{counter}", **fields})
        result.hops.append(hop)
        return hop

    def expand(
        owner: str,
        writes: list[WriteSpec],
        publishes: list[PublishSpec],
        parent: str | None,
        level: int,
        path: frozenset[tuple[str, str]],
    ) -> None:
        for write in writes:
            add(
                parent=parent,
                kind="db",
                service=owner,
                depth=level,
                write=write,
                label=f"{owner} writes {write.source}.{write.table} {write.op}",
            )
        for publish in publishes:
            sent = add(
                parent=parent,
                kind="publish",
                service=owner,
                depth=level,
                publish=publish,
                topic=publish.topic,
                broker=publish.broker,
                exchange=publish.exchange,
                stream=publish.stream,
                label=f"{owner} publishes {publish.topic}"
                + ("" if publish.broker == "kafka" else f" ({publish.broker})"),
            )
            for consumer, other in service_map.services.items():
                spec = other.on_consume.get(publish.topic)
                if spec is None:
                    continue
                edge = (consumer, publish.topic)
                if edge in path:
                    result.notes.append(f"cycle_stopped: {consumer} consumes {publish.topic}")
                    continue
                if level + 1 > depth:
                    result.notes.append(
                        f"depth_limit: {consumer} consumes {publish.topic} not followed"
                    )
                    continue
                got = add(
                    parent=sent.id,
                    kind="consume",
                    service=consumer,
                    depth=level + 1,
                    consume=spec,
                    topic=publish.topic,
                    broker=publish.broker,
                    exchange=publish.exchange,
                    stream=publish.stream,
                    label=f"{consumer} consumes {publish.topic}"
                    + ("" if publish.broker == "kafka" else f" ({publish.broker})"),
                )
                expand(consumer, spec.writes, spec.publishes, got.id, level + 1, path | {edge})

    spec = entry.routes[route]
    expand(service, spec.writes, spec.publishes, None, 1, frozenset())
    return result


def flows_text(service_map: ServiceMap) -> list[str]:
    """Readable flow lines generated from routes / on_consume (for analysis evidence)."""
    lines: list[str] = []
    for name, entry in service_map.services.items():
        for route, spec in entry.routes.items():
            for publish in spec.publishes:
                consumers = [
                    other
                    for other, item in service_map.services.items()
                    if publish.topic in item.on_consume
                ]
                lines.append(f"{name} {route} → {publish.topic} → {', '.join(consumers) or '-'}")
        for topic, consume in entry.on_consume.items():
            for publish in consume.publishes:
                consumers = [
                    other
                    for other, item in service_map.services.items()
                    if publish.topic in item.on_consume
                ]
                lines.append(f"{topic} → {name} → {publish.topic} → {', '.join(consumers) or '-'}")
    return lines
