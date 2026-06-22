"""Behavioural tests for the durable SQLite queue (stdlib only — no pytest dep).

Run from mcp/hindsight-gate/:  python -m tests.test_queue
"""

from __future__ import annotations

import asyncio
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.queue import Queue
from app.reducer import effective_mode

# The queue schema as it shipped before the submit+poll migration — used to prove
# the idempotent ADD COLUMN guard upgrades a real on-host queue.db in place.
_LEGACY_SCHEMA = """
CREATE TABLE queue (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    coalesce_key  TEXT    NOT NULL,
    namespace     TEXT    NOT NULL DEFAULT 'default',
    bank          TEXT    NOT NULL,
    document_id   TEXT,
    payload       TEXT    NOT NULL,
    state         TEXT    NOT NULL DEFAULT 'pending',
    operation_id  TEXT    NOT NULL,
    created_at    REAL    NOT NULL,
    updated_at    REAL    NOT NULL,
    started_at    REAL
);
"""


def _append(content, doc="chat-1", **kw):
    return {"content": content, "document_id": doc, "update_mode": "append", **kw}


def _replace(content, doc="sess-1", **kw):
    return {"content": content, "document_id": doc, "update_mode": "replace", **kw}


async def scenario_coalesce_appends():
    with tempfile.TemporaryDirectory() as d:
        q = Queue(str(Path(d) / "queue.db"))
        _, c1 = await q.enqueue("default", "personal", _append("A"))
        _, c2 = await q.enqueue("default", "personal", _append("B"))
        _, c3 = await q.enqueue("default", "personal", _append("C"))
        assert c1 is False and c2 is True and c3 is True, "first fresh, rest coalesced"
        pending, inflight = await q.counts()
        assert (pending, inflight) == (1, 0), f"one pending row, got {(pending, inflight)}"

        row = await q.claim_next()
        assert row is not None and row.payload["content"] == "A\nB\nC"
        assert effective_mode(row.payload) == "append"
        q.close()


async def scenario_replace_supersedes():
    with tempfile.TemporaryDirectory() as d:
        q = Queue(str(Path(d) / "queue.db"))
        await q.enqueue("default", "claude", _replace("turns 1-3"))
        await q.enqueue("default", "claude", _replace("turns 1-6"))
        pending, _ = await q.counts()
        assert pending == 1
        row = await q.claim_next()
        assert row.payload["content"] == "turns 1-6"
        q.close()


async def scenario_distinct_keys_independent():
    with tempfile.TemporaryDirectory() as d:
        q = Queue(str(Path(d) / "queue.db"))
        await q.enqueue("default", "personal", _append("X", doc="chat-1"))
        await q.enqueue("default", "personal", _append("Y", doc="chat-2"))
        pending, _ = await q.counts()
        assert pending == 2, f"distinct docs -> 2 rows, got {pending}"
        q.close()


async def scenario_inflight_not_coalesced_then_fresh_pending():
    """While a row is inflight, a new retain for the same key opens a FRESH pending
    row (not merged into the snapshot in flight)."""
    with tempfile.TemporaryDirectory() as d:
        q = Queue(str(Path(d) / "queue.db"))
        await q.enqueue("default", "personal", _append("A"))
        row = await q.claim_next()  # A -> inflight
        assert row.payload["content"] == "A"
        _, coalesced = await q.enqueue("default", "personal", _append("B"))
        assert coalesced is False, "must not coalesce into an inflight row"
        pending, inflight = await q.counts()
        assert (pending, inflight) == (1, 1)

        await q.complete(row.id)  # A delivered ok
        pending, inflight = await q.counts()
        assert (pending, inflight) == (1, 0)
        nxt = await q.claim_next()
        assert nxt.payload["content"] == "B"  # only B, no duplicated A
        q.close()


async def scenario_demote_merges_failed_inflight_in_order():
    """A failed inflight (older) folds in front of a pending row that appeared
    during its flight, preserving order."""
    with tempfile.TemporaryDirectory() as d:
        q = Queue(str(Path(d) / "queue.db"))
        await q.enqueue("default", "personal", _append("A"))
        row = await q.claim_next()  # A inflight
        await q.enqueue("default", "personal", _append("B"))  # fresh pending
        await q.demote(row.id)  # A delivery failed
        pending, inflight = await q.counts()
        assert (pending, inflight) == (1, 0), "merged back to a single pending row"
        nxt = await q.claim_next()
        assert nxt.payload["content"] == "A\nB", f"order preserved, got {nxt.payload['content']!r}"
        q.close()


async def scenario_recover_inflight_on_restart():
    with tempfile.TemporaryDirectory() as d:
        path = str(Path(d) / "queue.db")
        q = Queue(path)
        await q.enqueue("default", "personal", _append("A"))
        await q.claim_next()  # A -> inflight, then simulate crash (no complete)
        q.close()

        q2 = Queue(path)  # restart
        recovered = await q2.recover_inflight()
        assert recovered == 1
        pending, inflight = await q2.counts()
        assert (pending, inflight) == (1, 0)
        row = await q2.claim_next()
        assert row.payload["content"] == "A"
        q2.close()


async def scenario_operation_id_defaults_null():
    with tempfile.TemporaryDirectory() as d:
        q = Queue(str(Path(d) / "queue.db"))
        await q.enqueue("default", "personal", _append("A"))
        row = await q.claim_next()
        assert row.hindsight_operation_id is None, "new column defaults NULL"
        q.close()


async def scenario_set_operation_id_round_trip():
    with tempfile.TemporaryDirectory() as d:
        q = Queue(str(Path(d) / "queue.db"))
        await q.enqueue("default", "personal", _append("A"))
        row = await q.claim_next()
        await q.set_operation_id(row.id, "op-abc123")
        inflight = await q.list_inflight()
        assert len(inflight) == 1
        assert inflight[0].hindsight_operation_id == "op-abc123"
        q.close()


async def scenario_list_inflight_only_inflight():
    with tempfile.TemporaryDirectory() as d:
        q = Queue(str(Path(d) / "queue.db"))
        await q.enqueue("default", "personal", _append("A", doc="c1"))
        await q.enqueue("default", "personal", _append("B", doc="c2"))
        row = await q.claim_next()  # one -> inflight, the other stays pending
        assert (await q.list_inflight())[0].id == row.id
        assert len(await q.list_inflight()) == 1, "only the inflight row is returned"
        q.close()


async def scenario_recover_inflight_resume_vs_demote():
    """recover_inflight demotes id-less inflight rows but leaves id-bearing ones
    inflight for the scheduler to resume-poll."""
    with tempfile.TemporaryDirectory() as d:
        q = Queue(str(Path(d) / "queue.db"))
        # id-bearing inflight (submitted, mid-extraction at crash)
        await q.enqueue("default", "personal", _append("A", doc="c1"))
        resume_row = await q.claim_next()
        await q.set_operation_id(resume_row.id, "op-resume")
        # id-less inflight (crashed before submit)
        await q.enqueue("default", "personal", _append("B", doc="c2"))
        await q.claim_next()

        demoted = await q.recover_inflight()
        assert demoted == 1, f"only the id-less row is demoted, got {demoted}"
        pending, inflight = await q.counts()
        assert (pending, inflight) == (1, 1), f"got {(pending, inflight)}"
        survivors = await q.list_inflight()
        assert len(survivors) == 1 and survivors[0].hindsight_operation_id == "op-resume"
        q.close()


async def scenario_demote_clears_operation_id():
    with tempfile.TemporaryDirectory() as d:
        q = Queue(str(Path(d) / "queue.db"))
        await q.enqueue("default", "personal", _append("A"))
        row = await q.claim_next()
        await q.set_operation_id(row.id, "op-stale")
        await q.demote(row.id)  # failed/timeout -> back to pending, op id cleared
        nxt = await q.claim_next()
        assert nxt.hindsight_operation_id is None, "demote clears the abandoned op id"
        q.close()


async def scenario_legacy_db_migrates_in_place():
    """An existing pre-migration queue.db (no hindsight_operation_id column) gets
    the column added on open, and a row already in it reads back with NULL."""
    with tempfile.TemporaryDirectory() as d:
        path = str(Path(d) / "queue.db")
        legacy = sqlite3.connect(path)
        legacy.executescript(_LEGACY_SCHEMA)
        now = time.time()
        legacy.execute(
            "INSERT INTO queue (coalesce_key, namespace, bank, document_id, payload, "
            "state, operation_id, created_at, updated_at) "
            "VALUES ('k', 'default', 'personal', 'c1', '{\"content\": \"A\"}', "
            "'pending', 'synthetic-op', ?, ?)",
            (now, now),
        )
        legacy.commit()
        legacy.close()

        q = Queue(path)  # _migrate() must ADD COLUMN without error
        row = await q.claim_next()
        assert row is not None and row.hindsight_operation_id is None
        await q.set_operation_id(row.id, "op-new")  # column is usable
        assert (await q.list_inflight())[0].hindsight_operation_id == "op-new"
        q.close()


async def scenario_paused_flag_persists():
    with tempfile.TemporaryDirectory() as d:
        path = str(Path(d) / "queue.db")
        q = Queue(path)
        assert await q.get_flag("paused") is False
        await q.set_flag("paused", True)
        q.close()
        q2 = Queue(path)
        assert await q2.get_flag("paused") is True
        q2.close()


_SCENARIOS = [v for k, v in sorted(globals().items()) if k.startswith("scenario_")]

# Make the scenarios collectable by pytest too (the file also runs standalone via
# __main__ below). Guarded so `python -m tests.test_queue` works without pytest.
try:
    import pytest

    @pytest.mark.parametrize("scenario", _SCENARIOS, ids=[s.__name__ for s in _SCENARIOS])
    def test_scenario(scenario):
        asyncio.run(scenario())

except ImportError:  # pragma: no cover
    pass


async def _main():
    scenarios = [v for k, v in sorted(globals().items()) if k.startswith("scenario_")]
    failures = 0
    for s in scenarios:
        try:
            await s()
            print(f"  PASS {s.__name__}")
        except AssertionError as e:
            failures += 1
            print(f"  FAIL {s.__name__}: {e}")
    print(f"\n{len(scenarios) - failures}/{len(scenarios)} passed")
    return failures


if __name__ == "__main__":
    sys.exit(1 if asyncio.run(_main()) else 0)
