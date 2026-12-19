"""Bad run, group, and service ids must not create files outside the reports root."""

import inspect

import pytest

import qa_mcp.server as server
from qa_mcp.ids import SERVICE
from qa_mcp.paths import reports_root

BAD = ["../x", "/etc/passwd", "..%2f", "a" * 33, ""]


def _tools() -> list[tuple[str, object]]:
    found: list[tuple[str, object]] = []
    for name, fn in inspect.getmembers(server, inspect.isfunction):
        if name.startswith("_") or getattr(fn, "__module__", "") != "qa_mcp.server":
            continue
        sig = inspect.signature(fn)
        if sig.return_annotation is str:
            continue
        if {"run_id", "group_id", "service"} & set(sig.parameters):
            found.append((name, fn))
    return found


@pytest.mark.parametrize("fn_name,fn", _tools(), ids=[name for name, _fn in _tools()])
@pytest.mark.parametrize("bad", BAD)
async def test_bad_ids_do_not_escape(fn_name: str, fn: object, bad: str) -> None:
    del fn_name
    params = inspect.signature(fn).parameters
    if "service" in params and "run_id" not in params and SERVICE.fullmatch(bad):
        pytest.skip("this string is a legal service name")
    root = reports_root()
    parent = root.parent
    before = {path.resolve() for path in parent.rglob("*")}
    params = inspect.signature(fn).parameters
    kwargs: dict[str, object] = {}
    if "run_id" in params:
        kwargs["run_id"] = bad
    if "run_a" in params:
        kwargs["run_a"] = bad
    if "run_b" in params:
        kwargs["run_b"] = bad
    if "group_id" in params:
        kwargs["group_id"] = bad
    if "service" in params:
        kwargs["service"] = bad
    if "env" in params:
        kwargs["env"] = "local"
    if "source" in params:
        kwargs["source"] = "http://127.0.0.1:9/openapi.json"
    if "markdown" in params:
        kwargs["markdown"] = "x"
    if "method" in params:
        kwargs["method"] = "GET"
    if "path" in params:
        kwargs["path"] = "/orders"
    if "step_yaml" in params:
        kwargs["step_yaml"] = "name: a\ncall: GET /health\n"
    if "scenario_path" in params:
        kwargs["scenario_path"] = bad
    if "json_patch" in params:
        kwargs["json_patch"] = "[]"
    if "rationale" in params:
        kwargs["rationale"] = "because"
    if "prefix" in params:
        kwargs["prefix"] = "secret"
    result = fn(**kwargs)
    if inspect.iscoroutine(result):
        result = await result
    assert isinstance(result, dict)
    assert result.get("ok") is False
    created = {path.resolve() for path in parent.rglob("*")} - before
    escaped = [path for path in created if not path.is_relative_to(root.resolve())]
    assert escaped == []
