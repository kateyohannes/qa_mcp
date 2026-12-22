"""Load an OpenAPI document into an endpoint index with compiled response validators."""

import json
import re
from collections.abc import Callable
from typing import Any
from urllib.parse import urlparse, urlsplit

import httpx
import jsonref
import yaml
from fastjsonschema import JsonSchemaException
from fastjsonschema import compile as compile_fast
from jsonschema import Draft202012Validator
from openapi_spec_validator import validate
from prance import ResolvingParser
from pydantic import BaseModel, ConfigDict, Field

Validator = Callable[[object], list[str]]


class Param(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    name: str
    location: str
    required: bool = False
    schema_: dict[str, Any] | None = Field(default=None, alias="schema")


class Endpoint(BaseModel):
    method: str
    path: str
    operation_id: str | None = None
    summary: str = ""
    params: list[Param] = Field(default_factory=list)
    request_schema: dict[str, Any] | None = None
    responses: dict[str, dict[str, Any]] = Field(default_factory=dict)
    security: list[str] = Field(default_factory=list)
    # True when the operation sets `security` itself (`security: []` means public).
    security_explicit: bool = False
    path_regex: str


class LoadedSpec(BaseModel):
    model_config = {"arbitrary_types_allowed": True}

    service: str
    source: str
    version: str
    endpoints: list[Endpoint]
    warnings: list[str] = Field(default_factory=list)
    validators: dict[tuple[str, str, str], Validator] = Field(default_factory=dict)
    # components.securitySchemes (OAS 3) or securityDefinitions (Swagger 2), and the
    # document-level default `security` requirement names.
    security_schemes: dict[str, dict[str, Any]] = Field(default_factory=dict)
    default_security: list[str] = Field(default_factory=list)

    def find(self, method: str, path: str) -> Endpoint | None:
        concrete = path.split("?", 1)[0]
        verb = method.upper()
        for endpoint in self.endpoints:
            if endpoint.method == verb and re.fullmatch(endpoint.path_regex, concrete):
                return endpoint
        return None

    def check_response(self, method: str, path: str, status: int, body: object) -> list[str]:
        endpoint = self.find(method, path)
        if endpoint is None:
            return [f"no endpoint for {method.upper()} {path}"]
        key = (endpoint.method, endpoint.path, str(status))
        validator = self.validators.get(key) or self.validators.get(
            (endpoint.method, endpoint.path, "default")
        )
        if validator is None:
            return [f"no response schema for {status}"]
        return validator(body)


SPECS: dict[str, LoadedSpec] = {}


CACHE_HITS = 0
CACHE_MISSES = 0


def load_openapi(service: str, source: str) -> dict[str, Any]:
    global CACHE_HITS, CACHE_MISSES
    cached = SPECS.get(service)
    if cached is not None and cached.source == source:
        CACHE_HITS += 1
        from qa_mcp.ops.metrics import SCHEMA_CACHE

        SCHEMA_CACHE.labels(result="hit").inc()
        return {"endpoints": len(cached.endpoints), "warnings": cached.warnings, "cached": True}
    CACHE_MISSES += 1
    from qa_mcp.ops.metrics import SCHEMA_CACHE

    SCHEMA_CACHE.labels(result="miss").inc()
    from qa_mcp.paths import allow_spec_source

    allow_spec_source(source)
    document, warnings = _load_document(source)
    try:
        validate(document)
    except Exception as exc:
        warnings.append(str(exc))
    version = str(document.get("openapi") or document.get("swagger") or "")
    endpoints, validators = _index(version, document, warnings)
    loaded = LoadedSpec(
        service=service,
        source=source,
        version=version,
        endpoints=endpoints,
        warnings=warnings,
        validators=validators,
        security_schemes=_schemes(document),
        default_security=_requirement_names(document.get("security")),
    )
    SPECS[service] = loaded
    return {"endpoints": len(endpoints), "warnings": warnings}


def list_endpoints(service: str, filter: str | None = None) -> dict[str, Any]:
    loaded = _require(service)
    lines = [
        f"{item.method} {item.path} — {item.summary}".rstrip(" —") for item in loaded.endpoints
    ]
    if filter:
        needle = filter.lower()
        lines = [line for line in lines if needle in line.lower()]
    return {"endpoints": lines[:200], "truncated": len(lines) > 200}


def describe_endpoint(service: str, method: str, path: str) -> dict[str, Any]:
    loaded = _require(service)
    endpoint = loaded.find(method, path) or _by_template(loaded, method, path)
    if endpoint is None:
        return {"ok": False, "error": f"no endpoint {method.upper()} {path}"}
    payload = {
        "method": endpoint.method,
        "path": endpoint.path,
        "operation_id": endpoint.operation_id,
        "summary": endpoint.summary,
        "params": [param.model_dump(by_alias=True) for param in endpoint.params],
        "request_schema": _bounded(endpoint.request_schema),
        "responses": _bounded({code: schema for code, schema in endpoint.responses.items()}),
        "security": endpoint.security,
    }
    return payload


def _require(service: str) -> LoadedSpec:
    try:
        return SPECS[service]
    except KeyError as exc:
        raise KeyError(f"openapi for {service!r} is not loaded") from exc


def _by_template(loaded: LoadedSpec, method: str, path: str) -> Endpoint | None:
    verb = method.upper()
    for endpoint in loaded.endpoints:
        if endpoint.method == verb and endpoint.path == path:
            return endpoint
    return None


def _bounded(value: object, limit: int = 4000) -> object:
    if value is None:
        return None
    text = json.dumps(value)
    if len(text) <= limit:
        return value
    return {"truncated": True, "preview": text[:limit]}


def _load_document(source: str) -> tuple[dict[str, Any], list[str]]:
    warnings: list[str] = []
    try:
        parser = ResolvingParser(url=source, backend="openapi-spec-validator", strict=False)
        spec = parser.specification
        if isinstance(spec, dict):
            return spec, warnings
        warnings.append("prance returned a non-mapping document")
    except Exception as exc:
        warnings.append(f"prance: {exc}")
    text = _read_source(source)
    raw = yaml.safe_load(text)
    if not isinstance(raw, dict):
        raise ValueError("OpenAPI document must be a mapping")
    resolved = jsonref.replace_refs(raw, proxies=False)
    if not isinstance(resolved, dict):
        raise ValueError("OpenAPI document must be a mapping")
    return resolved, warnings


def _read_source(source: str) -> str:
    parsed = urlparse(source)
    if parsed.scheme in {"http", "https"}:
        response = httpx.get(source, timeout=httpx.Timeout(30.0, connect=5.0))
        response.raise_for_status()
        return response.text
    return source if "\n" in source or source.lstrip().startswith("{") else _read_path(source)


def _read_path(source: str) -> str:
    from pathlib import Path

    return Path(source).read_text(encoding="utf-8")


def _index(
    version: str,
    document: dict[str, Any],
    warnings: list[str],
) -> tuple[list[Endpoint], dict[tuple[str, str, str], Validator]]:
    endpoints: list[Endpoint] = []
    validators: dict[tuple[str, str, str], Validator] = {}
    paths = document.get("paths") or {}
    if not isinstance(paths, dict):
        warnings.append("paths is not a mapping")
        return endpoints, validators
    for path, item in paths.items():
        if not isinstance(item, dict):
            continue
        for method, operation in item.items():
            if method.lower() not in {"get", "post", "put", "patch", "delete", "head", "options"}:
                continue
            if not isinstance(operation, dict):
                continue
            verb = method.upper()
            responses = _response_schemas(operation.get("responses") or {})
            endpoint = Endpoint(
                method=verb,
                path=str(path),
                operation_id=operation.get("operationId"),
                summary=str(operation.get("summary") or ""),
                params=_params(operation.get("parameters") or []),
                request_schema=_json_schema(operation.get("requestBody")),
                responses=responses,
                security=[
                    name
                    for req in operation.get("security") or []
                    if isinstance(req, dict)
                    for name in req
                ],
                security_explicit="security" in operation,
                path_regex=compile_path(str(path)),
            )
            endpoints.append(endpoint)
            for status, schema in responses.items():
                validators[(verb, str(path), status)] = _compile(version, schema, warnings)
    return endpoints, validators


def _response_schemas(responses: dict[Any, Any]) -> dict[str, dict[str, Any]]:
    found: dict[str, dict[str, Any]] = {}
    for status, payload in responses.items():
        schema = _json_schema(payload)
        if schema is not None:
            found[str(status)] = schema
    return found


def _json_schema(payload: Any) -> dict[str, Any] | None:
    if not isinstance(payload, dict):
        return None
    if "schema" in payload or "content" in payload or "$ref" in payload:
        content = payload.get("content")
        if isinstance(content, dict):
            for media in content.values():
                schema = media.get("schema") if isinstance(media, dict) else None
                if isinstance(schema, dict):
                    return schema
        schema = payload.get("schema")
        if isinstance(schema, dict):
            return schema
    return None


def _params(raw: list[Any]) -> list[Param]:
    params: list[Param] = []
    for item in raw:
        if not isinstance(item, dict) or "name" not in item:
            continue
        schema = item.get("schema")
        params.append(
            Param(
                name=str(item["name"]),
                location=str(item.get("in") or "query"),
                required=bool(item.get("required")),
                schema=schema if isinstance(schema, dict) else None,
            )
        )
    return params


def compile_path(path: str) -> str:
    parts: list[str] = []
    for segment in path.split("/"):
        if segment.startswith("{") and segment.endswith("}"):
            name = segment[1:-1]
            parts.append(f"(?P<{name}>[^/]+)")
        else:
            parts.append(re.escape(segment))
    return "^" + "/".join(parts) + "$"


def _compile(version: str, schema: dict[str, Any], warnings: list[str]) -> Validator:
    if version.startswith("3.0"):
        try:
            compiled = compile_fast(schema)

            def check_fast(instance: object, _compiled: Any = compiled) -> list[str]:
                try:
                    _compiled(instance)
                except JsonSchemaException as exc:
                    path = ".".join(str(part) for part in getattr(exc, "path", []) or [])
                    text = getattr(exc, "message", None) or str(exc)
                    return [f"{path}: {text}".lstrip(": ")]
                return []

            return check_fast
        except Exception as exc:
            warnings.append(f"fastjsonschema: {exc}")
    validator = Draft202012Validator(schema)

    def check_draft(instance: object) -> list[str]:
        return [f"{err.json_path}: {err.message}" for err in validator.iter_errors(instance)]

    return check_draft


def _schemes(document: dict[str, Any]) -> dict[str, dict[str, Any]]:
    components = document.get("components")
    found = components.get("securitySchemes") if isinstance(components, dict) else None
    if not isinstance(found, dict):
        found = document.get("securityDefinitions")
    if not isinstance(found, dict):
        return {}
    return {str(name): dict(item) for name, item in found.items() if isinstance(item, dict)}


def _requirement_names(requirements: object) -> list[str]:
    names: list[str] = []
    if isinstance(requirements, list):
        for item in requirements:
            if isinstance(item, dict):
                names.extend(str(name) for name in item)
    return names


SPEC_PATHS = ("/openapi.json", "/v3/api-docs", "/swagger.json", "/openapi.yaml", "/api-docs")


def bound_spec(service: str, base_url: str, source: str | None = None) -> LoadedSpec | None:
    """Never substitute a different service or another environment's endpoint."""
    loaded = SPECS.get(service)
    if loaded is None:
        return None
    if source:
        return loaded if loaded.source == source else None
    return loaded if _under(loaded.source, base_url) else None


def _under(source: str, base_url: str) -> bool:
    """Same scheme, host and port, below the base path. localhost and 127.0.0.1 are one host
    here, as they are in the spec-source allowlist."""
    from qa_mcp.paths import same_host

    given, base = urlsplit(source), urlsplit(base_url)
    return (
        given.scheme == base.scheme
        and same_host(given.hostname, base.hostname)
        and given.port == base.port
        and given.path.startswith(base.path.rstrip("/") + "/")
    )


def ensure_loaded(service: str, base_url: str) -> LoadedSpec:
    """The service's OpenAPI: already loaded, or fetched from its base URL at the usual paths
    (FastAPI, springdoc, swagger). The base URL is a configured one, so it passes the
    spec-source allowlist."""
    # Explicitly imported files remain available to offline discovery. The runner
    # uses bound_spec directly and requires an environment binding for local files.
    loaded = SPECS.get(service)
    if loaded and loaded.source.startswith(("http://", "https://")):
        loaded = bound_spec(service, base_url)
    if loaded is not None:
        return loaded
    tried: list[str] = []
    for path in SPEC_PATHS:
        source = base_url.rstrip("/") + path
        try:
            load_openapi(service, source)
        except Exception as exc:
            tried.append(f"{path}: {str(exc)[:80]}")
            continue
        found = bound_spec(service, base_url)
        if found is not None and found.endpoints:
            return found
        SPECS.pop(service, None)
        tried.append(f"{path}: no endpoints")
    raise ValueError(f"no OpenAPI found for {service} at {base_url} ({'; '.join(tried)})")
