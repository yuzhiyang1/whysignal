FROM ghcr.io/astral-sh/uv:0.7.12 AS uv

FROM python:3.12.11-slim AS builder

COPY --from=uv /uv /uvx /usr/local/bin/
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy
WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-install-project

COPY alembic.ini ./
COPY migrations ./migrations
COPY src ./src
COPY tests ./tests
COPY data/demo ./data/demo
RUN uv sync --locked


FROM python:3.12.11-slim AS runtime

RUN apt-get update \
    && apt-get install --yes --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 whysignal \
    && useradd --uid 1000 --gid whysignal --create-home --shell /usr/sbin/nologin whysignal
COPY --from=uv /uv /uvx /usr/local/bin/

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_NO_SYNC=1 \
    SEMANTICA_PATH=/app/data/semantica
WORKDIR /app

COPY --from=builder --chown=whysignal:whysignal /app /app
RUN mkdir -p /app/data/semantica/agent_state \
    && touch /app/data/semantica/provenance.db \
    && chown -R whysignal:whysignal /app/data/semantica \
    && chmod 0777 /app/data/semantica

USER whysignal
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=5 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=2).read()"]

# 数据库可用后仍必须显式完成迁移，迁移失败时 API 不会带病对外提供服务。
CMD ["sh", "-c", "uv run alembic upgrade head && exec uv run uvicorn whysignal.main:app --host 0.0.0.0 --port 8000"]
