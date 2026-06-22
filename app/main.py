"""hindsight-gate — a controllable queue in front of Hindsight's retain API.

A transparent HTTP reverse proxy to Hindsight (``upstream``) with one special
case: **retain** (``POST /v1/{ns}/banks/{bank}/memories``) is accepted instantly,
held in a durable per-document coalescing queue, and drained to Hindsight one op
at a time only during configured time-of-day windows — so GPU-heavy memory
extraction never fights interactive inference for the RTX 4090.

Everything else (recall, /config, /health, /operations, /openapi.json, …) is
forwarded verbatim, so a single base-URL swap on a producer is all it takes.

Run with a SINGLE uvicorn worker: the one-pending-per-key invariant and the
single-drain-worker pacing both assume one event loop over one SQLite file.
"""

from __future__ import annotations

import json
import logging
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse

from . import proxy
from .config import load_config
from .metrics import Metrics
from .queue import Queue
from .scheduler import Scheduler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("hindsight_gate")


@asynccontextmanager
async def lifespan(app: FastAPI):
    cfg = load_config()
    queue = Queue(cfg.db_path)
    metrics = Metrics()
    scheduler = Scheduler(cfg, queue, metrics)
    proxy_client = httpx.AsyncClient(
        base_url=cfg.upstream,
        timeout=httpx.Timeout(cfg.proxy_timeout_seconds, connect=10.0),
    )

    app.state.cfg = cfg
    app.state.queue = queue
    app.state.metrics = metrics
    app.state.scheduler = scheduler
    app.state.proxy_client = proxy_client

    await scheduler.start()
    logger.info(
        "hindsight-gate ready: upstream=%s tz=%s windows=%s",
        cfg.upstream,
        cfg.timezone,
        [(w.start, w.end) for w in cfg.windows],
    )
    try:
        yield
    finally:
        await scheduler.stop()
        await proxy_client.aclose()
        queue.close()


app = FastAPI(title="hindsight-gate", lifespan=lifespan)


# --- gate-owned endpoints (must precede the catch-all) ---------------------


@app.get("/healthz")
async def healthz():
    """Liveness for the compose healthcheck. Stays 200 even if Hindsight is down
    (the gate still accepts and durably queues retains)."""
    return {"status": "ok"}


@app.get("/metrics")
async def metrics_endpoint(request: Request):
    st = request.app.state
    pending, inflight = await st.queue.counts()
    text = st.metrics.render(
        queue_depth=pending + inflight,
        pending=pending,
        inflight=inflight,
        paused=st.scheduler.paused,
        in_window=st.scheduler.is_in_window(),
    )
    return PlainTextResponse(text, media_type="text/plain; version=0.0.4")


@app.post("/admin/flush")
async def admin_flush(request: Request):
    """Drain the queue now, regardless of window or pause, until empty."""
    st = request.app.state
    st.scheduler.request_flush()
    pending, inflight = await st.queue.counts()
    return {"status": "flushing", "pending": pending, "inflight": inflight}


@app.post("/admin/pause")
async def admin_pause(request: Request):
    await request.app.state.scheduler.set_paused(True)
    return {"status": "paused"}


@app.post("/admin/resume")
async def admin_resume(request: Request):
    await request.app.state.scheduler.set_paused(False)
    return {"status": "resumed"}


# --- retain intercept ------------------------------------------------------
# Matches exactly POST /v1/{ns}/banks/{bank}/memories — NOT /memories/recall or
# /memories/list (those carry an extra path segment and fall through to passthrough).


@app.post("/v1/{namespace}/banks/{bank}/memories")
async def retain(namespace: str, bank: str, request: Request):
    st = request.app.state
    raw = await request.body()
    try:
        data = json.loads(raw)
    except Exception:
        # Not JSON we understand — forward verbatim, never silently drop.
        return await proxy.forward(st.proxy_client, request, body=raw)

    items = data.get("items") if isinstance(data, dict) else None
    if not isinstance(items, list) or not items:
        return await proxy.forward(st.proxy_client, request, body=raw)

    op_ids: list[str] = []
    for item in items:
        if not isinstance(item, dict) or not str(item.get("content", "")).strip():
            continue
        op_id, coalesced = await st.queue.enqueue(namespace, bank, item)
        op_ids.append(op_id)
        st.metrics.retain_received_total += 1
        if coalesced:
            st.metrics.coalesced_total += 1

    if not op_ids:
        # Nothing enqueuable (e.g. all-empty content) — let Hindsight handle it.
        return await proxy.forward(st.proxy_client, request, body=raw)

    # Synthetic RetainResponse — producers read only operation_id (for logging).
    return JSONResponse(
        {
            "success": True,
            "bank_id": bank,
            "items_count": len(op_ids),
            "async": True,
            "operation_id": op_ids[0],
            "operation_ids": op_ids,
        }
    )


# --- transparent passthrough (catch-all, defined last) ---------------------


@app.api_route(
    "/{path:path}",
    methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
)
async def passthrough(path: str, request: Request):
    return await proxy.forward(request.app.state.proxy_client, request)
