"""Window scheduler + single drain worker.

The gate is the **sole GPU pacing authority** for memory extraction: outside the
configured time-of-day windows it accumulates and coalesces only; inside a window
it drains **one op at a time** (concurrency = 1). Each op is submitted to Hindsight
with ``async:true`` (which returns an ``operation_id`` immediately and runs the
extraction on Hindsight's own worker); the gate then **polls** ``/operations/{id}``
until the op is terminal before claiming the next row. The throttle is therefore
*submission gating*, not an inline blocking call — per-op runtime is bounded by
``op_deadline_seconds`` rather than an httpx read timeout. Optional
``spacing_seconds`` adds breathing room between ops.
"""

from __future__ import annotations

import asyncio
import logging
import time
import urllib.parse
from datetime import datetime
from datetime import time as dtime
from zoneinfo import ZoneInfo

import httpx

from .config import GateConfig, Window
from .metrics import Metrics
from .queue import Queue, Row

logger = logging.getLogger("hindsight_gate.scheduler")

# After a failed delivery, wait this long before trying the next op so a hard-down
# Hindsight doesn't get hammered in a tight loop.
_FAILURE_BACKOFF = 30.0

# Operation status buckets — ``_parse_operation_status`` is the single place they
# are read. The live Hindsight contract was confirmed on-host (Step 0, see
# DEPLOY.md): GET /v1/{ns}/banks/{bank}/operations/{id} returns 200 with a
# ``status`` enum of pending|processing|completed|failed|cancelled|not_found.
# The sets stay deliberately broad (tolerating alternate spellings) but include
# every observed value: ``completed`` (success) and ``failed``/``cancelled``/
# ``not_found`` (failure); ``pending``/``processing`` fall through to "running".
_SUCCESS_STATES = {"succeeded", "success", "completed", "complete", "done", "finished", "ok"}
_FAILURE_STATES = {
    "failed", "failure", "error", "errored",
    "cancelled", "canceled", "aborted", "not_found",
}


def _parse_hhmm(value: str) -> dtime:
    h, m = value.split(":")
    return dtime(hour=int(h), minute=int(m))


def in_window(now_t: dtime, windows: list[Window]) -> bool:
    """True if ``now_t`` falls within any window. Windows may wrap midnight."""
    for w in windows:
        start = _parse_hhmm(w.start)
        end = _parse_hhmm(w.end)
        if start <= end:
            if start <= now_t < end:
                return True
        else:  # wraps midnight, e.g. 23:00 -> 06:00
            if now_t >= start or now_t < end:
                return True
    return False


class Scheduler:
    def __init__(self, cfg: GateConfig, queue: Queue, metrics: Metrics) -> None:
        self.cfg = cfg
        self.queue = queue
        self.metrics = metrics
        self.paused = False
        self._tz = ZoneInfo(cfg.timezone)
        self._stop = asyncio.Event()
        self._wake = asyncio.Event()  # breaks the idle sleep early
        self._flush = asyncio.Event()  # drain-now-until-empty, ignoring window+pause
        self._task: asyncio.Task | None = None
        # Short timeout — both the async submit POST and each poll GET are quick
        # calls now; the long extraction runs on Hindsight's own worker.
        self._client = httpx.AsyncClient(
            base_url=cfg.upstream,
            timeout=httpx.Timeout(cfg.submit_timeout_seconds, connect=10.0),
        )

    # --- lifecycle ---------------------------------------------------------

    async def start(self) -> None:
        self.paused = await self.queue.get_flag("paused", default=False)
        recovered = await self.queue.recover_inflight()
        if recovered:
            logger.info(
                "Recovered %d inflight row(s) without a Hindsight op id to pending after restart",
                recovered,
            )
        if not self.cfg.windows:
            logger.warning("No drain windows configured — gate will only drain on /admin/flush")
        self._task = asyncio.create_task(self.run(), name="drain-worker")

    async def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=5.0)
            except (TimeoutError, asyncio.CancelledError):
                self._task.cancel()
        await self._client.aclose()

    # --- admin controls ----------------------------------------------------

    async def set_paused(self, paused: bool) -> None:
        self.paused = paused
        await self.queue.set_flag("paused", paused)
        self._wake.set()

    def request_flush(self) -> None:
        self._flush.set()
        self._wake.set()

    # --- window evaluation -------------------------------------------------

    def is_in_window(self) -> bool:
        now_t = datetime.now(self._tz).time()
        return in_window(now_t, self.cfg.windows)

    def _should_drain_now(self) -> bool:
        if self._flush.is_set():
            return True
        if self.paused:
            return False
        return self.is_in_window()

    # --- main loop ---------------------------------------------------------

    async def _resume_inflight(self) -> None:
        """Before the main loop, resume polling any inflight op that survived a
        restart with a persisted Hindsight op id — one at a time, so the GPU never
        runs two extractions at once. (Rows without an op id were already demoted
        by ``recover_inflight``.) Runs inside the worker task, not ``start()``, so a
        long-running resumed op never blocks app startup / ``/healthz``."""
        rows = await self.queue.list_inflight()
        if not rows:
            return
        logger.info("Resuming poll for %d inflight op(s) after restart", len(rows))
        for row in rows:
            if self._stop.is_set():
                return
            op_id = row.hindsight_operation_id
            if not op_id:  # defensive; recover_inflight already demoted these
                continue
            await self._poll_until_terminal(row, op_id)

    async def run(self) -> None:
        await self._resume_inflight()
        while not self._stop.is_set():
            try:
                if not self._should_drain_now():
                    await self._sleep(self.cfg.poll_interval_seconds)
                    continue

                row = await self.queue.claim_next()
                if row is None:
                    # Queue empty — a flush request is satisfied.
                    if self._flush.is_set():
                        self._flush.clear()
                        logger.info("Flush complete — queue empty")
                    await self._sleep(self.cfg.poll_interval_seconds)
                    continue

                ok = await self._deliver(row)
                await self._sleep(self.cfg.spacing_seconds if ok else _FAILURE_BACKOFF)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Drain loop error")
                await self._sleep(self.cfg.poll_interval_seconds)

    async def _deliver(self, row: Row) -> bool:
        """Submit one row to Hindsight (async:true), persist the returned op id, then
        poll the operation to a terminal state. Returns success."""
        operation_id = await self._submit(row)
        if operation_id is None:
            await self.queue.demote(row.id)
            self.metrics.drain_failed_total += 1
            return False
        self.metrics.submitted_total += 1
        # Persist before polling so a restart resumes this op (no duplicate submit).
        await self.queue.set_operation_id(row.id, operation_id)
        return await self._poll_until_terminal(row, operation_id)

    async def _submit(self, row: Row) -> str | None:
        """POST the row with ``async:true``. Returns Hindsight's ``operation_id``, or
        None on non-2xx / exception / missing id (caller demotes + counts failure)."""
        item = dict(row.payload)
        # Drop a null update_mode so Hindsight applies its own default (replace).
        if item.get("update_mode") is None:
            item.pop("update_mode", None)
        body = {"items": [item], "async": True}
        ns = urllib.parse.quote(row.namespace, safe="")
        bank = urllib.parse.quote(row.bank, safe="")
        url = f"/v1/{ns}/banks/{bank}/memories"
        doc = row.document_id or "(no-doc)"
        try:
            logger.info(
                "Submitting op for bank=%s doc=%s (%d chars)",
                row.bank,
                doc,
                len(item.get("content", "")),
            )
            resp = await self._client.post(url, json=body)
            if resp.status_code == 200:
                try:
                    operation_id = resp.json().get("operation_id")
                except Exception:
                    operation_id = None
                if operation_id:
                    logger.info("Submitted op=%s for bank=%s doc=%s", operation_id, row.bank, doc)
                    return str(operation_id)
                logger.warning(
                    "Hindsight 200 but no operation_id for bank=%s doc=%s: %s",
                    row.bank,
                    doc,
                    resp.text[:300],
                )
                return None
            logger.warning(
                "Hindsight returned %d for bank=%s doc=%s: %s",
                resp.status_code,
                row.bank,
                doc,
                resp.text[:300],
            )
        except Exception as e:
            logger.warning("Submit failed for bank=%s doc=%s: %s", row.bank, doc, e)
        return None

    async def _poll_until_terminal(self, row: Row, operation_id: str) -> bool:
        """Poll GET /operations/{id} until the op is terminal, the deadline passes,
        or a stop is requested. Returns True only on terminal success.

        On stop mid-poll the row is left **inflight** (no demote) so a restart
        resumes it via the persisted op id.
        """
        doc = row.document_id or "(no-doc)"
        # Operations are namespaced under the bank (confirmed on-host, Step 0):
        # GET /v1/{ns}/banks/{bank}/operations/{id}. The bare /operations/{id}
        # path returns 404.
        ns = urllib.parse.quote(row.namespace, safe="")
        bank = urllib.parse.quote(row.bank, safe="")
        op = urllib.parse.quote(operation_id, safe="")
        url = f"/v1/{ns}/banks/{bank}/operations/{op}"
        deadline = time.monotonic() + self.cfg.op_deadline_seconds
        while True:
            if self._stop.is_set():
                logger.info(
                    "Stop requested while polling op=%s — leaving inflight for restart resume",
                    operation_id,
                )
                return False
            try:
                resp = await self._client.get(url)
                status = self._parse_operation_status(resp)
            except Exception as e:
                # Transient poll error — keep polling until the deadline.
                logger.warning("Poll error for op=%s: %s", operation_id, e)
                status = "running"

            if status == "succeeded":
                await self.queue.complete(row.id)
                self.metrics.drained_total += 1
                self.metrics.last_drain_timestamp = time.time()
                logger.info("Drained op=%s for bank=%s doc=%s", operation_id, row.bank, doc)
                return True
            if status == "failed":
                logger.warning(
                    "Op=%s reported failure for bank=%s doc=%s", operation_id, row.bank, doc
                )
                await self.queue.demote(row.id)
                self.metrics.drain_failed_total += 1
                return False
            if time.monotonic() >= deadline:
                logger.warning(
                    "Op=%s exceeded op_deadline_seconds (%.0fs) for bank=%s doc=%s — demoting",
                    operation_id,
                    self.cfg.op_deadline_seconds,
                    row.bank,
                    doc,
                )
                await self.queue.demote(row.id)
                self.metrics.drain_timeout_total += 1
                return False
            await self._sleep(self.cfg.op_poll_interval_seconds)

    @staticmethod
    def _parse_operation_status(resp: httpx.Response) -> str:
        """Map an operation status response to ``running`` | ``succeeded`` | ``failed``.

        **The single place the Hindsight operations schema is encoded** (contract
        confirmed on-host, Step 0 — see DEPLOY.md):
          * 404 / 4xx → terminal failure (operation gone / bad request)
          * 5xx → treated as a transient blip → keep polling (``running``)
          * JSON ``status`` (real key; ``state``/``phase`` kept as defensive
            fallbacks) matched against the success/failure sets — ``completed`` →
            succeeded; ``failed``/``cancelled``/``not_found`` → failed;
            ``pending``/``processing`` → running. An ``error`` field or
            ``done``/``completed`` boolean serves as a last-resort fallback.
        """
        sc = resp.status_code
        if sc == 404 or 400 <= sc < 500:
            return "failed"
        if sc >= 500:
            return "running"
        try:
            data = resp.json()
        except Exception:
            return "running"
        if not isinstance(data, dict):
            return "running"
        # The status may be nested under an "operation" object.
        inner = data.get("operation")
        if isinstance(inner, dict):
            data = inner
        for key in ("status", "state", "phase"):
            val = data.get(key)
            if isinstance(val, str):
                v = val.strip().lower()
                if v in _SUCCESS_STATES:
                    return "succeeded"
                if v in _FAILURE_STATES:
                    return "failed"
                return "running"
        # No recognised status field — fall back to boolean signals.
        if data.get("error"):
            return "failed"
        if data.get("done") is True or data.get("completed") is True or data.get("finished") is True:
            return "succeeded"
        return "running"

    async def _sleep(self, seconds: float) -> None:
        """Sleep, but wake early if stop/flush/pause-change fires."""
        try:
            await asyncio.wait_for(self._wake.wait(), timeout=max(0.1, seconds))
        except TimeoutError:
            pass
        finally:
            self._wake.clear()
