# hindsight-gate — energy-aware retain queue in front of Hindsight.
# Single-worker FastAPI app; do NOT add --workers (see app/main.py).
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev
COPY app ./app
# Default config baked in; the compose stack bind-mounts ./config.yaml over it.
COPY config.yaml ./config.yaml
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH=/app \
    HINDSIGHT_GATE_CONFIG=/app/config.yaml \
    HINDSIGHT_GATE_DATA=/app/data \
    PYTHONUNBUFFERED=1
EXPOSE 8888
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD ["python", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://localhost:8888/healthz', timeout=3).status==200 else 1)"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8888"]
