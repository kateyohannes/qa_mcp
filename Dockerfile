FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.9.18 /uv /uvx /bin/
WORKDIR /app
COPY . .
RUN uv sync --frozen --no-dev
EXPOSE 9000
CMD ["uv", "run", "qa-mcp"]
