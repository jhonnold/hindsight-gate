"""Durable, coalescing retain queue backed by SQLite (WAL).

Invariant: **at most one ``pending`` row per ``coalesce_key``** — enforced by a
partial unique index and by serializing all writes through a single
``asyncio.Lock`` (the gate runs one uvicorn worker, one event loop).

Row lifecycle::

    pending  --claim-->  inflight  --complete(HTTP 200)-->  (deleted)
                              |
                              +--fail / restart--> demote back to pending

While a row is ``inflight`` (submitted to Hindsight with ``async:true`` and being
polled to completion) it is *out of the pending slot*, so a new retain for the
same document lands in a **fresh** pending row instead of mutating the snapshot
already in flight. That keeps coalescing byte-identical to sequential appends and
avoids re-appending content Hindsight has already absorbed.

Once submitted, the inflight row carries Hindsight's real ``hindsight_operation_id``
so a gate restart can **resume polling** the existing extraction instead of
re-submitting it (a duplicate GPU run). Inflight rows that crashed *before* submit
(no op id) are demoted back to pending on startup.

The DB lock is **never held across the upstream HTTP call** — the drain worker
claims under the lock, releases, submits + polls, then re-acquires to finalize.
Enqueues from producers proceed throughout.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass
from typing import Any

from .reducer import make_coalesce_key, reduce

_SCHEMA = """
CREATE TABLE IF NOT EXISTS queue (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    coalesce_key  TEXT    NOT NULL,
    namespace     TEXT    NOT NULL DEFAULT 'default',
    bank          TEXT    NOT NULL,
    document_id   TEXT,
    payload       TEXT    NOT NULL,           -- JSON-encoded retain item
    state         TEXT    NOT NULL DEFAULT 'pending',  -- 'pending' | 'inflight'
    operation_id  TEXT    NOT NULL,           -- synthetic op id returned to the producer
    hindsight_operation_id TEXT,              -- Hindsight's real async op id (set after submit)
    created_at    REAL    NOT NULL,
    updated_at    REAL    NOT NULL,
    started_at    REAL
);

-- At most one PENDING row per document. Inflight rows are exempt, so a row being
-- delivered can coexist with a freshly-enqueued pending row for the same key.
CREATE UNIQUE INDEX IF NOT EXISTS idx_queue_pending_key
    ON queue(coalesce_key) WHERE state = 'pending';

CREATE INDEX IF NOT EXISTS idx_queue_state ON queue(state, created_at);

CREATE TABLE IF NOT EXISTS gate_state (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


@dataclass
class Row:
    id: int
    coalesce_key: str
    namespace: str
    bank: str
    document_id: str | None
    payload: dict[str, Any]
    state: str
    operation_id: str
    created_at: float
    updated_at: float
    started_at: float | None
    hindsight_operation_id: str | None = None

    @classmethod
    def from_sqlite(cls, r: sqlite3.Row) -> Row:
        return cls(
            id=r["id"],
            coalesce_key=r["coalesce_key"],
            namespace=r["namespace"],
            bank=r["bank"],
            document_id=r["document_id"],
            payload=json.loads(r["payload"]),
            state=r["state"],
            operation_id=r["operation_id"],
            created_at=r["created_at"],
            updated_at=r["updated_at"],
            started_at=r["started_at"],
            hindsight_operation_id=r["hindsight_operation_id"],
        )


class Queue:
    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        self._lock = asyncio.Lock()
        os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(_SCHEMA)
        self._migrate()
        self._conn.commit()

    def _migrate(self) -> None:
        """Idempotently bring an existing on-host queue.db up to the current schema.

        ``CREATE TABLE IF NOT EXISTS`` does not add columns to a table that already
        exists, so the ``hindsight_operation_id`` column is added here for DBs
        created before the submit+poll migration. A fresh DB already has it (it is
        in ``_SCHEMA``), so the ALTER raises "duplicate column" — which we swallow.
        """
        try:
            self._conn.execute("ALTER TABLE queue ADD COLUMN hindsight_operation_id TEXT")
        except sqlite3.OperationalError as e:
            if "duplicate column" not in str(e).lower():
                raise

    def close(self) -> None:
        self._conn.close()

    # --- enqueue -----------------------------------------------------------

    async def enqueue(self, namespace: str, bank: str, item: dict[str, Any]) -> tuple[str, bool]:
        """Accept a retain item, coalescing into any pending row for its document.

        Returns ``(operation_id, coalesced)`` where ``coalesced`` is True when the
        item was folded into an already-pending op (vs. inserted fresh). The commit
        happens before returning, so the durable record exists before the producer
        gets its synthetic op id (no loss on crash).
        """
        document_id = item.get("document_id")
        key = (
            make_coalesce_key(namespace, bank, document_id)
            if document_id
            else f"uuid{uuid.uuid4().hex}"
        )
        op_id = uuid.uuid4().hex
        now = time.time()

        async with self._lock:
            cur = self._conn.execute(
                "SELECT * FROM queue WHERE coalesce_key = ? AND state = 'pending'", (key,)
            )
            existing = cur.fetchone()
            if existing is None:
                self._conn.execute(
                    "INSERT INTO queue (coalesce_key, namespace, bank, document_id, payload, state, "
                    "operation_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?)",
                    (key, namespace, bank, document_id, json.dumps(item), op_id, now, now),
                )
                self._conn.commit()
                return op_id, False

            merged = reduce(json.loads(existing["payload"]), item)
            self._conn.execute(
                "UPDATE queue SET payload = ?, operation_id = ?, updated_at = ? WHERE id = ?",
                (json.dumps(merged), op_id, now, existing["id"]),
            )
            self._conn.commit()
            return op_id, True

    # --- drain lifecycle ---------------------------------------------------

    async def claim_next(self) -> Row | None:
        """Atomically move the oldest pending row to ``inflight`` and return it.

        Returns None if nothing is pending. Releasing the row from the pending slot
        lets concurrent enqueues for the same key open a fresh pending row.
        """
        now = time.time()
        async with self._lock:
            cur = self._conn.execute(
                "SELECT * FROM queue WHERE state = 'pending' ORDER BY created_at LIMIT 1"
            )
            r = cur.fetchone()
            if r is None:
                return None
            self._conn.execute(
                "UPDATE queue SET state = 'inflight', started_at = ? WHERE id = ?", (now, r["id"])
            )
            self._conn.commit()
            row = Row.from_sqlite(r)
            row.state = "inflight"
            row.started_at = now
            return row

    async def complete(self, row_id: int) -> None:
        """Delete an inflight row after Hindsight returned 200."""
        async with self._lock:
            self._conn.execute("DELETE FROM queue WHERE id = ?", (row_id,))
            self._conn.commit()

    async def demote(self, row_id: int) -> None:
        """Return an inflight row to pending (drain failed, or restart recovery).

        If a fresh pending row appeared for the same key while this row was in
        flight, the failed (older) content is folded *in front* of it so ordering
        and the one-pending-per-key invariant both hold; otherwise the row simply
        flips back to pending.
        """
        async with self._lock:
            cur = self._conn.execute("SELECT * FROM queue WHERE id = ?", (row_id,))
            r = cur.fetchone()
            if r is None:
                return
            inflight = Row.from_sqlite(r)

            cur = self._conn.execute(
                "SELECT * FROM queue WHERE coalesce_key = ? AND state = 'pending'",
                (inflight.coalesce_key,),
            )
            pending = cur.fetchone()
            now = time.time()
            if pending is None:
                # Back to a clean pending row: clear the (now-abandoned) Hindsight op
                # id so the next claim re-submits and gets a fresh extraction.
                self._conn.execute(
                    "UPDATE queue SET state = 'pending', started_at = NULL, "
                    "hindsight_operation_id = NULL, updated_at = ? WHERE id = ?",
                    (now, row_id),
                )
            else:
                # older (failed inflight) + newer (pending) -> single pending op.
                merged = reduce(inflight.payload, json.loads(pending["payload"]))
                self._conn.execute(
                    "UPDATE queue SET payload = ?, updated_at = ? WHERE id = ?",
                    (json.dumps(merged), now, pending["id"]),
                )
                self._conn.execute("DELETE FROM queue WHERE id = ?", (row_id,))
            self._conn.commit()

    async def set_operation_id(self, row_id: int, op_id: str) -> None:
        """Persist Hindsight's real async op id onto an inflight row so a restart
        can resume polling it instead of re-submitting a duplicate extraction."""
        async with self._lock:
            self._conn.execute(
                "UPDATE queue SET hindsight_operation_id = ?, updated_at = ? WHERE id = ?",
                (op_id, time.time(), row_id),
            )
            self._conn.commit()

    async def list_inflight(self) -> list[Row]:
        """Return all currently-inflight rows (oldest first) for restart resume."""
        async with self._lock:
            cur = self._conn.execute(
                "SELECT * FROM queue WHERE state = 'inflight' ORDER BY created_at"
            )
            return [Row.from_sqlite(r) for r in cur.fetchall()]

    async def recover_inflight(self) -> int:
        """On startup, demote inflight rows that have **no** persisted Hindsight op
        id — they crashed before/at submit, so there is no extraction to resume and
        they must restart from pending. Rows that **do** carry an op id are left
        inflight for the scheduler to resume-poll (see ``list_inflight``). Returns
        the count demoted."""
        async with self._lock:
            cur = self._conn.execute(
                "SELECT id FROM queue WHERE state = 'inflight' "
                "AND (hindsight_operation_id IS NULL OR hindsight_operation_id = '')"
            )
            ids = [r["id"] for r in cur.fetchall()]
        for row_id in ids:
            await self.demote(row_id)
        return len(ids)

    # --- introspection -----------------------------------------------------

    async def counts(self) -> tuple[int, int]:
        """Return ``(pending, inflight)`` counts."""
        async with self._lock:
            cur = self._conn.execute(
                "SELECT state, COUNT(*) AS n FROM queue GROUP BY state"
            )
            by_state = {r["state"]: r["n"] for r in cur.fetchall()}
        return by_state.get("pending", 0), by_state.get("inflight", 0)

    async def pending_count(self) -> int:
        async with self._lock:
            cur = self._conn.execute("SELECT COUNT(*) AS n FROM queue WHERE state = 'pending'")
            return cur.fetchone()["n"]

    # --- gate_state (paused flag, persisted across restarts) ---------------

    async def get_flag(self, key: str, default: bool = False) -> bool:
        async with self._lock:
            cur = self._conn.execute("SELECT value FROM gate_state WHERE key = ?", (key,))
            r = cur.fetchone()
            if r is None:
                return default
            return r["value"] == "1"

    async def set_flag(self, key: str, value: bool) -> None:
        async with self._lock:
            self._conn.execute(
                "INSERT INTO gate_state (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, "1" if value else "0"),
            )
            self._conn.commit()
