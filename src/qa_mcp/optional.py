"""Optional backends. Each one's library is an extra, so a plain install stays small.

Install what you use: `uv sync --extra mongo --extra nats`, or everything with `--all-extras`
(`pip install 'qa-mcp[all]'`). Code imports these libraries lazily and calls `need()` first,
so a missing extra fails with an install hint instead of a bare ImportError.
"""

import importlib.util

EXTRAS: dict[str, str] = {
    "oracledb": "oracle",
    "motor": "mongo",
    "pymysql": "mysql",
    "pymysqlreplication": "mysql",
    "aio_pika": "rabbitmq",
    "nats": "nats",
    "hvac": "vault",
    "schemathesis": "fuzz",
}


class MissingExtra(RuntimeError):
    """A backend's library is not installed."""


def need(module: str) -> None:
    """Raise MissingExtra with the install command when `module` is not importable."""
    if importlib.util.find_spec(module) is not None:
        return
    extra = EXTRAS.get(module, module)
    raise MissingExtra(
        f"{module} is not installed. Install the '{extra}' extra: "
        f"uv sync --extra {extra} (or pip install 'qa-mcp[{extra}]'; --all-extras for everything)"
    )
