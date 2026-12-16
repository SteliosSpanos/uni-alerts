FROM python:3.12-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:0.13.9 /uv /bin/uv 

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0 \
    UV_NO_EDITABLE=1 
WORKDIR /app

COPY pyproject.toml uv.lock ./ 
COPY packages/alerts-core/pyproject.toml packages/alerts-core/
COPY services/scraper/pyproject.toml services/scraper/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --package alerts-core --extra migrate --no-install-workspace

COPY packages/alerts-core packages/alerts-core
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --package alerts-core --extra migrate 

FROM python:3.12-slim 

RUN useradd --system --uid 10001 --no-create-home app 
WORKDIR /app 

COPY --from=builder /app/.venv /app/.venv 
COPY alembic.ini ./ 
COPY migrations migrations 
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 

USER 10001 

CMD ["alembic", "upgrade", "head"]
