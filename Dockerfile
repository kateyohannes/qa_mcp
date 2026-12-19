# qa-mcp server and worker image. Build: docker build -t qa-mcp .
# Server (MCP over stdio): docker run -i qa-mcp
# Worker:                  docker run qa-mcp qa-worker --concurrency 50
FROM python:3.12-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.9.18 /uv /uvx /bin/
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
# EXTRAS: space-separated `--extra x` flags, or --all-extras (default) for every backend.
ARG EXTRAS=--all-extras
RUN uv sync --frozen --no-dev --no-install-project $EXTRAS
COPY src ./src
RUN uv sync --frozen --no-dev $EXTRAS

FROM python:3.12-slim
RUN useradd --create-home --uid 10001 qa
WORKDIR /app
COPY --from=build --chown=qa:qa /app /app
COPY --chown=qa:qa config ./config
COPY --chown=qa:qa examples ./examples
COPY --chown=qa:qa suites ./suites
COPY --chown=qa:qa load ./load
COPY --chown=qa:qa schemas ./schemas
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1 QA_MCP_LOG_FORMAT=json
USER qa
EXPOSE 9000
CMD ["qa-mcp"]
