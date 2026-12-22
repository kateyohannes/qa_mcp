"""Locate project files from a name or a path."""

import atexit
import hashlib
import os
import re
import tempfile
from collections.abc import Iterable
from pathlib import Path
from urllib.parse import urlsplit

import yaml

from qa_mcp.ids import SERVICE, validate_group_id, validate_run_id, validate_service


def _client_workspace(hint: str) -> Path:
    """An editor can launch global servers before a folder is open."""
    candidate = Path(hint.strip())
    for path in (candidate, Path.cwd()):
        if not path.is_absolute() or not path.is_dir():
            continue
        root = path.resolve()
        if root in (Path.home().resolve(), Path(root.anchor), Path.home() / ".cursor"):
            continue
        if path == candidate or any(
            (root / marker).exists()
            for marker in (
                ".git",
                ".qa-mcp",
                ".cursor",
                "pyproject.toml",
                "package.json",
                "go.mod",
                "Cargo.toml",
                "pubspec.yaml",
                "pom.xml",
                "build.gradle",
            )
        ):
            return root
    session = tempfile.TemporaryDirectory(prefix="qa-mcp-session-")
    atexit.register(session.cleanup)
    return Path(session.name)


def initialize_workspace() -> None:
    """Pin stdio and its child workers to the launching project before opening storage."""
    workspace = os.environ.get("QA_MCP_WORKSPACE", "").strip()
    if os.environ.get("QA_MCP_HOME") or os.environ.get("QA_MCP_CONFIG_ROOTS"):
        return
    if not workspace and "QA_MCP_WORKSPACE_HINT" in os.environ:
        workspace = str(_client_workspace(os.environ["QA_MCP_WORKSPACE_HINT"]))
    if not workspace:
        cwd = Path.cwd().resolve()
        if cwd == Path(__file__).resolve().parents[2] or cwd in (Path.home(), Path(cwd.anchor)):
            return
        workspace = str(cwd)
    root = Path(workspace).expanduser()
    if not root.is_absolute() or not root.is_dir():
        raise ValueError("QA_MCP_WORKSPACE must be an existing absolute project directory")
    root = root.resolve()
    if root in (Path.home().resolve(), Path(root.anchor)):
        raise ValueError("QA_MCP_WORKSPACE is too broad")
    home = root / ".qa-mcp"
    for folder in ("", "config", "environments", "scenarios", "suites", "load", "maps", "reports"):
        directory = home / folder
        if directory.is_symlink():
            raise ValueError(f"workspace directory cannot be a symlink: {directory}")
        directory.mkdir(mode=0o700, exist_ok=True)
    ignore = home / ".gitignore"
    try:
        with ignore.open("x", encoding="utf-8") as stream:
            stream.write("/reports/\n.env\n.env.*\n*.db*\n")
    except FileExistsError:
        pass
    os.environ["QA_MCP_HOME"] = str(home)
    os.environ.setdefault("QA_MCP_ALLOW_EXAMPLES", "0")
    os.environ.setdefault("QA_MCP_QUEUE", "memory")


def project_root() -> Path:
    """qa-mcp's home: bundled examples/suites/load, `reports/` and the default store.

    QA_MCP_HOME if set; else the source checkout this module runs from (`uv run`, editable
    installs, the Docker image); else ~/.qa-mcp for an installed wheel, which has no checkout.
    The home is also an allowed root for config files, so `/` and your home folder are refused.
    """
    configured = os.environ.get("QA_MCP_HOME", "").strip()
    if configured:
        home = Path(configured).expanduser().resolve()
        if home == Path(home.anchor) or home == Path.home().resolve():
            raise ValueError(f"QA_MCP_HOME {configured!r} is too broad")
        home.mkdir(parents=True, exist_ok=True)
        return home
    # CLI invocations in an initialized project must use the same store as stdio.
    local = Path.cwd() / ".qa-mcp"
    checkout = Path(__file__).resolve().parents[2]
    if (
        local.parent != checkout
        and not os.environ.get("QA_MCP_CONFIG_ROOTS")
        and local.is_dir()
        and not local.is_symlink()
    ):
        return local
    return _install_home()


def _install_home() -> Path:
    checkout = Path(__file__).resolve().parents[2]
    if (checkout / "pyproject.toml").is_file() and (checkout / "src" / "qa_mcp").is_dir():
        return checkout
    home = Path.home() / ".qa-mcp"
    home.mkdir(parents=True, exist_ok=True)
    return home


def report_stores() -> list[Path]:
    """Every default SQLite store on this machine a server may use, this process's first.

    A server registered with QA_MCP_CONFIG_ROOTS keeps its store under reports/projects/<hash>,
    which a terminal without that variable would not look in. An explicit QA_MCP_REPORTS names
    the only store."""
    current = reports_root() / "qa.db"
    if os.environ.get("QA_MCP_REPORTS", "").strip():
        return [current]
    found = [current]
    for home in (project_root(), _install_home()):
        found.append(home / "reports" / "qa.db")
        found.extend(sorted((home / "reports" / "projects").glob("*/qa.db")))
    return list(dict.fromkeys(path for path in found if path == current or path.is_file()))


def default_config_file(name: str) -> Path:
    """`<home>/config/<name>` when you override it, else the copy shipped in the package."""
    override = project_root() / "config" / name
    if override.is_file():
        return override
    return Path(__file__).resolve().parent / "defaults" / name


def reports_root() -> Path:
    """Report files live here. QA_MCP_REPORTS overrides the project reports directory."""
    configured = os.environ.get("QA_MCP_REPORTS", "").strip()
    root = Path(configured) if configured else project_root() / "reports"
    if not configured and (projects := config_roots()):
        namespace = os.pathsep.join(map(str, projects))
        root = root / "projects" / hashlib.sha256(namespace.encode()).hexdigest()[:24]
    root.mkdir(parents=True, exist_ok=True)
    return root


def _inside(root: Path, path: Path) -> Path:
    resolved = path.resolve()
    if not resolved.is_relative_to(root.resolve()):
        raise ValueError("invalid path")
    return resolved


def run_dir(run_id: str) -> Path:
    """Directory for one run. The id must be 32 hex characters."""
    return _inside(reports_root(), reports_root() / validate_run_id(run_id))


def group_index_file(group_id: str) -> Path:
    """Index entry for one failure group. The id is the 16-hex signature."""
    root = reports_root() / "group-index"
    return _inside(root, root / f"{validate_group_id(group_id)}.json")


def evidence_file(run_id: str, evidence_id: str) -> Path:
    name = re.sub(r"[^A-Za-z0-9_.-]", "_", evidence_id)
    if not name or name in {".", ".."}:
        raise ValueError("invalid evidence_id")
    directory = run_dir(run_id) / "evidence"
    return _inside(directory, directory / f"{name}.json")


def fuzz_file(service: str) -> Path:
    directory = reports_root() / "fuzz"
    return _inside(directory, directory / f"{validate_service(service)}.json")


def config_roots() -> list[Path]:
    """Extra project folders a person allowed when registering the server.

    QA_MCP_CONFIG_ROOTS is os.pathsep-separated (":" on macOS/Linux). Each root may hold
    environments/, scenarios/, suites/, load/, maps/ and a service-map.yaml. Tools never take
    a root as an argument, so the agent cannot widen what qa-mcp reads.
    """
    raw = os.environ.get("QA_MCP_CONFIG_ROOTS", "")
    roots: list[Path] = []
    for item in raw.split(os.pathsep):
        if not item.strip():
            continue
        path = Path(item.strip()).expanduser().resolve()
        if not path.is_dir():
            raise ValueError(f"QA_MCP_CONFIG_ROOTS entry {item!r} is not a directory")
        if path == Path(path.anchor) or path == Path.home().resolve():
            raise ValueError(f"QA_MCP_CONFIG_ROOTS entry {item!r} is too broad")
        roots.append(path)
    return roots


def sandbox_roots() -> list[Path]:
    """Extra roots for tests. QA_MCP_SANDBOX_ROOTS is os.pathsep-separated."""
    raw = os.environ.get("QA_MCP_SANDBOX_ROOTS", "")
    return [Path(item).resolve() for item in raw.split(os.pathsep) if item.strip()]


def _config_roots(*relatives: str) -> list[Path]:
    allow_examples = os.environ.get("QA_MCP_ALLOW_EXAMPLES", "1") == "1"
    roots: list[Path] = []
    for relative in relatives:
        parent = relative.split("{name}")[0].rstrip("/")
        if parent.endswith(".yaml") or parent.endswith(".yml"):
            parent = str(Path(parent).parent)
        if not parent or parent == ".":
            roots.append(project_root())
            continue
        if not allow_examples and "examples" in Path(parent).parts:
            continue
        roots.append(project_root() / parent)
    bundled = roots
    roots = []
    for base in config_roots():
        for relative in relatives:
            parent = relative.split("{name}")[0].rstrip("/")
            if parent.endswith(".yaml") or parent.endswith(".yml"):
                parent = str(Path(parent).parent)
            if parent == "examples":
                roots.extend([base / "maps", base])
            elif not parent or parent == "." or parent.startswith("examples/"):
                continue
            else:
                roots.append(base / parent)
    return roots + bundled + sandbox_roots()


def resolve_allowed(name: str, *relatives: str) -> Path:
    """A config name, or a path that resolves inside one of the named roots."""
    roots = _config_roots(*relatives)
    if SERVICE.fullmatch(name) and "/" not in name and "\\" not in name:
        for root in roots:
            candidate = (root / f"{name}.yaml").resolve()
            if candidate.is_file() and candidate.is_relative_to(root.resolve()):
                return candidate
        raise FileNotFoundError(name)
    given = Path(name)
    bases = [*config_roots(), project_root()]
    candidates = [given] if given.is_absolute() else [base / given for base in bases]
    for candidate in candidates:
        resolved = candidate.resolve()
        for root in roots:
            if resolved.is_relative_to(root.resolve()) and resolved.is_file():
                return resolved
    raise ValueError("path is outside the allowed roots")


def resolve_named_file(name: str, *relatives: str) -> Path:
    return resolve_allowed(name, *relatives)


def allow_spec_source(source: str) -> None:
    """OpenAPI and AsyncAPI sources are a configured base URL or a project file."""
    parsed = urlsplit(source)
    if parsed.scheme == "file" or source.startswith("file:"):
        raise ValueError("spec source is not allowed")
    if parsed.scheme in {"http", "https"}:
        needle = (_host(parsed.hostname), parsed.port)
        if needle not in _configured_origins():
            raise ValueError("spec URL is not a configured base URL")
        return
    candidate = Path(source)
    if not candidate.is_absolute():
        candidate = project_root() / candidate
    resolved = candidate.resolve()
    allowed = [project_root(), *config_roots(), *sandbox_roots()]
    if not resolved.is_file() or not any(resolved.is_relative_to(root) for root in allowed):
        raise ValueError("spec file is outside the project")


def same_host(left: str | None, right: str | None) -> bool:
    return _host(left) == _host(right)


def _host(hostname: str | None) -> str:
    if hostname in {"localhost", "127.0.0.1"}:
        return "localhost"
    return hostname or ""


def _configured_origins() -> set[tuple[str, int | None]]:
    origins: set[tuple[str, int | None]] = set()
    directories = [project_root() / "environments"]
    if os.environ.get("QA_MCP_ALLOW_EXAMPLES", "1") == "1":
        directories.append(project_root() / "examples" / "environments")
    directories.extend(base / "environments" for base in config_roots())
    for directory in directories:
        if directory.is_dir():
            _origins_from(directory.glob("*.yaml"), origins)
    for root in sandbox_roots():
        if root.is_dir():
            _origins_from(root.rglob("*.yaml"), origins)
    return origins


def _origins_from(paths: Iterable[Path], origins: set[tuple[str, int | None]]) -> None:
    for path in paths:
        if not path.is_file():
            continue
        loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
        urls = loaded.get("base_urls", {}) if isinstance(loaded, dict) else {}
        if not isinstance(urls, dict):
            continue
        for url in urls.values():
            parsed = urlsplit(str(url))
            origins.add((_host(parsed.hostname), parsed.port))
