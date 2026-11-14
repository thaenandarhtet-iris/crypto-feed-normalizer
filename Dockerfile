FROM python:3.12-slim

# Same uv as the lockfile was made with, so `--locked` resolves identically.
COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /bin/uv

ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONUNBUFFERED=1 PATH=/app/.venv/bin:$PATH
WORKDIR /app

# Dependencies first: this layer is cached until uv.lock changes.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-dev --no-install-project

COPY src ./src
COPY config ./config
RUN uv sync --locked --no-dev

# Not root: the data volume is owned by the droplet's deploy user (uid 1000).
RUN useradd --uid 1000 --create-home feednorm
USER feednorm

ARG GIT_SHA=unknown
ENV FEEDNORM_GIT_SHA=$GIT_SHA

CMD ["feednorm", "run", "--data", "/data"]
