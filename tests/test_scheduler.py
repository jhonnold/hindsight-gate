"""Drain-worker tests for the submit+poll flow.

Mocks the upstream by replacing ``scheduler._client.post`` / ``.get`` with
``AsyncMock`` — no HTTP, no extra test deps. Each ``test_*`` is a sync wrapper
around ``asyncio.run`` so it runs under plain ``pytest`` with no async plugin.

Run from mcp/hindsight-gate/:  python -m pytest tests/test_scheduler.py
"""

from __future__ import annotations

import asyncio
import dataclasses
import sys
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.config import GateConfig
from app.metrics import Metrics
from app.queue import Queue
from app.scheduler import Scheduler


class FakeResp:
    """Minimal stand-in for an httpx.Response (status_code + json()/text)."""

    def __init__(self, status_code: int = 200, json_data=None, text: str = ""):
        self.status_code = status_code
        self._json = json_data
        self.text = text

    def json(self):
        if self._json is None:
            raise ValueError("no json body")
        return self._json


def _make(tmp: str, **cfg_over) -> tuple[Scheduler, Queue, Metrics]:
    base = GateConfig(
        timezone="America/Phoenix",
        upstream="http://hindsight:8888",
        op_poll_interval_seconds=0.01,
        op_deadline_seconds=30.0,
        submit_timeout_seconds=5.0,
    )
    cfg = dataclasses.replace(base, **cfg_over)
    queue = Queue(str(Path(tmp) / "queue.db"))
    metrics = Metrics()
    sched = Scheduler(cfg, queue, metrics)
    return sched, queue, metrics


def _item(content="A", doc="c1", mode="append"):
    return {"content": content, "document_id": doc, "update_mode": mode}


def _run(coro):
    return asyncio.run(coro)


# --- submit + poll happy path ----------------------------------------------


async def _submit_poll_success():
    with tempfile.TemporaryDirectory() as d:
        sched, q, m = _make(d)
        await q.enqueue("default", "personal", _item())
        row = await q.claim_next()

        sched._client.post = AsyncMock(
            return_value=FakeResp(200, {"operation_id": "op-1"})
        )
        sched._client.get = AsyncMock(
            side_effect=[
                FakeResp(200, {"status": "running"}),
                FakeResp(200, {"status": "succeeded"}),
            ]
        )

        ok = await sched._deliver(row)
        assert ok is True
        assert m.submitted_total == 1 and m.drained_total == 1
        assert m.drain_failed_total == 0 and m.drain_timeout_total == 0
        pending, inflight = await q.counts()
        assert (pending, inflight) == (0, 0), "row deleted on success"
        await sched._client.aclose()
        q.close()


def test_submit_poll_success():
    _run(_submit_poll_success())


# --- terminal failure -------------------------------------------------------


async def _poll_failure_demotes():
    with tempfile.TemporaryDirectory() as d:
        sched, q, m = _make(d)
        await q.enqueue("default", "personal", _item())
        row = await q.claim_next()

        sched._client.post = AsyncMock(return_value=FakeResp(200, {"operation_id": "op-2"}))
        sched._client.get = AsyncMock(return_value=FakeResp(200, {"status": "failed"}))

        ok = await sched._deliver(row)
        assert ok is False
        assert m.submitted_total == 1 and m.drain_failed_total == 1
        assert m.drained_total == 0
        pending, inflight = await q.counts()
        assert (pending, inflight) == (1, 0), "demoted back to pending"
        await sched._client.aclose()
        q.close()


def test_poll_failure_demotes():
    _run(_poll_failure_demotes())


# --- deadline exceeded ------------------------------------------------------


async def _deadline_exceeded_demotes():
    with tempfile.TemporaryDirectory() as d:
        sched, q, m = _make(d, op_deadline_seconds=0.05, op_poll_interval_seconds=0.01)
        await q.enqueue("default", "personal", _item())
        row = await q.claim_next()

        sched._client.post = AsyncMock(return_value=FakeResp(200, {"operation_id": "op-3"}))
        sched._client.get = AsyncMock(return_value=FakeResp(200, {"status": "running"}))

        ok = await sched._deliver(row)
        assert ok is False
        assert m.drain_timeout_total == 1
        assert m.drained_total == 0 and m.drain_failed_total == 0
        pending, inflight = await q.counts()
        assert (pending, inflight) == (1, 0), "demoted after deadline"
        await sched._client.aclose()
        q.close()


def test_deadline_exceeded_demotes():
    _run(_deadline_exceeded_demotes())


# --- submit non-2xx ---------------------------------------------------------


async def _submit_non_2xx_no_id():
    with tempfile.TemporaryDirectory() as d:
        sched, q, m = _make(d)
        await q.enqueue("default", "personal", _item())
        row = await q.claim_next()

        sched._client.post = AsyncMock(return_value=FakeResp(503, text="upstream down"))
        sched._client.get = AsyncMock()  # must not be called

        ok = await sched._deliver(row)
        assert ok is False
        assert m.submitted_total == 0 and m.drain_failed_total == 1
        sched._client.get.assert_not_called()
        pending, inflight = await q.counts()
        assert (pending, inflight) == (1, 0)
        # No op id was persisted (row was demoted; re-claim shows NULL).
        nxt = await q.claim_next()
        assert nxt.hindsight_operation_id is None
        await sched._client.aclose()
        q.close()


def test_submit_non_2xx_no_id():
    _run(_submit_non_2xx_no_id())


# --- restart resume ---------------------------------------------------------


async def _restart_resume_polls_without_resubmit():
    """Pre-seed an inflight row with a persisted op id (as a crash mid-extraction
    would leave it); the worker's resume path (invoked at the top of run()) must
    poll it to terminal without re-POSTing a submit."""
    with tempfile.TemporaryDirectory() as d:
        sched, q, m = _make(d)
        await q.enqueue("default", "personal", _item())
        row = await q.claim_next()
        await q.set_operation_id(row.id, "op-resume")

        # recover_inflight must leave the id-bearing row inflight.
        demoted = await q.recover_inflight()
        assert demoted == 0

        sched._client.post = AsyncMock()  # must NOT be called
        sched._client.get = AsyncMock(return_value=FakeResp(200, {"status": "succeeded"}))

        await sched._resume_inflight()

        sched._client.post.assert_not_called()
        assert m.drained_total == 1
        pending, inflight = await q.counts()
        assert (pending, inflight) == (0, 0), "resumed op completed"
        await sched._client.aclose()
        q.close()


def test_restart_resume_polls_without_resubmit():
    _run(_restart_resume_polls_without_resubmit())


# --- real on-host schema (Step 0 confirmed) ---------------------------------


async def _poll_uses_namespaced_url():
    """The poll GET must hit the namespaced operations path confirmed on-host:
    /v1/{ns}/banks/{bank}/operations/{id}. The bare /operations/{id} returns 404."""
    with tempfile.TemporaryDirectory() as d:
        sched, q, m = _make(d)
        await q.enqueue("default", "personal", _item())
        row = await q.claim_next()

        sched._client.post = AsyncMock(return_value=FakeResp(200, {"operation_id": "op-ns"}))
        sched._client.get = AsyncMock(return_value=FakeResp(200, {"status": "completed"}))

        ok = await sched._deliver(row)
        assert ok is True and m.drained_total == 1
        # httpx is called positionally: client.get(url)
        called_url = sched._client.get.call_args.args[0]
        assert called_url == "/v1/default/banks/personal/operations/op-ns", called_url
        await sched._client.aclose()
        q.close()


def test_poll_uses_namespaced_url():
    _run(_poll_uses_namespaced_url())


async def _real_status_completed_succeeds():
    """Real success spelling is ``completed`` (not ``succeeded``)."""
    with tempfile.TemporaryDirectory() as d:
        sched, q, m = _make(d)
        await q.enqueue("default", "personal", _item())
        row = await q.claim_next()

        sched._client.post = AsyncMock(return_value=FakeResp(200, {"operation_id": "op-c"}))
        sched._client.get = AsyncMock(
            side_effect=[
                FakeResp(200, {"status": "pending"}),
                FakeResp(200, {"status": "processing"}),
                FakeResp(200, {"status": "completed"}),
            ]
        )

        ok = await sched._deliver(row)
        assert ok is True and m.drained_total == 1 and m.drain_failed_total == 0
        await sched._client.aclose()
        q.close()


def test_real_status_completed_succeeds():
    _run(_real_status_completed_succeeds())


async def _not_found_status_fails():
    """A 200 body with status ``not_found`` is terminal failure, not keep-polling."""
    with tempfile.TemporaryDirectory() as d:
        sched, q, m = _make(d)
        await q.enqueue("default", "personal", _item())
        row = await q.claim_next()

        sched._client.post = AsyncMock(return_value=FakeResp(200, {"operation_id": "op-nf"}))
        sched._client.get = AsyncMock(return_value=FakeResp(200, {"status": "not_found"}))

        ok = await sched._deliver(row)
        assert ok is False and m.drain_failed_total == 1
        assert m.drain_timeout_total == 0, "not_found is terminal, must not wait for deadline"
        pending, inflight = await q.counts()
        assert (pending, inflight) == (1, 0)
        await sched._client.aclose()
        q.close()


def test_not_found_status_fails():
    _run(_not_found_status_fails())
