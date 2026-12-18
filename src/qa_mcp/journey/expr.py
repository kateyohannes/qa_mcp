"""Resolve journey expressions: `$.request.*`, `$.response.*`, `$.event.*`, `$.row.*`,
`{{ var }}` templates, or literals."""

from collections.abc import Callable
from typing import Any

from jsonpath_ng.parser import parse as parse_jsonpath

SCOPES = ("request", "response", "event", "row")


class Missing:
    """An expression that found nothing (different from a real None value)."""

    def __repr__(self) -> str:
        return "<missing>"


MISSING = Missing()


def parse_scope(expression: str) -> tuple[str, str] | None:
    """`$.event.order_id` → ("event", "$.order_id"). None when it isn't a scoped path."""
    if not expression.startswith("$."):
        return None
    rest = expression[2:]
    scope, _, tail = rest.partition(".")
    scope = scope.split("[", 1)[0]
    if scope not in SCOPES:
        return None
    remainder = expression[2 + len(scope) :]
    return scope, "$" + remainder if remainder else "$"


def valid(expression: object) -> str | None:
    """Return an error message for a malformed expression, else None."""
    if not isinstance(expression, str) or not expression.startswith("$"):
        return None
    scoped = parse_scope(expression)
    if scoped is None:
        return f"{expression!r} must start with one of " + ", ".join(f"$.{s}" for s in SCOPES)
    try:
        parse_jsonpath(scoped[1])
    except Exception as exc:
        return f"{expression!r} is not valid JSONPath: {exc}"
    return None


def resolve(
    expression: object,
    scopes: dict[str, object],
    context: dict[str, Any],
    secret: Callable[[str], str],
) -> object:
    if not isinstance(expression, str):
        return expression
    scoped = parse_scope(expression)
    if scoped is not None:
        scope, path = scoped
        document = scopes.get(scope)
        if document is None:
            return MISSING
        if path == "$":
            return document
        matches = parse_jsonpath(path).find(document)
        return matches[0].value if matches else MISSING
    if "{{" in expression:
        from qa_mcp.runner.step import _render

        try:
            return _render(expression, context, secret)
        except Exception:
            return MISSING
    return expression


def same(left: object, right: object) -> bool:
    """Equality that tolerates `42` vs `"42"` (rendered templates are strings)."""
    if isinstance(left, Missing) or isinstance(right, Missing):
        return False
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    if left == right:
        return True
    for a, b in ((left, right), (right, left)):
        if isinstance(a, (int, float)) and isinstance(b, str):
            try:
                return a == type(a)(b)
            except ValueError:
                return False
    return False
