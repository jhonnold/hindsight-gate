"""Coalescing reducer for queued Hindsight retains.

A retain "item" is the dict the producer POSTs inside ``{"items": [...]}`` — it
carries ``content``, ``document_id``, ``update_mode`` and friends. The gate holds
**at most one pending item per ``coalesce_key`` = (bank, document_id)** and folds
each new arrival into the one already waiting.

The rules (decided in the design session — *replace supersedes; appends merge*):

* incoming **replace** → drop whatever is pending, keep only the new full
  snapshot. (Claude Code re-sends the entire transcript every 3 turns; the newest
  is a superset of the older.)
* incoming **append**, pending **append** → merge ``older + "\\n" + newer``. This
  is byte-identical to two sequential server-side appends (Hindsight joins with
  ``"\\n"`` — orchestrator.py:1133), so coalescing N Open WebUI exchanges into one
  queued append yields exactly what N sequential appends would have.
* incoming **append**, pending **replace** → fold the append into the replace's
  content, stay ``replace`` (defensive; producers never mix modes on one key).
* missing ``update_mode`` → treated as **replace** (Hindsight's own default).

On every merge the newest call's tags / metadata / context / timestamp win
(last-write-wins — extraction does not depend on them).

These functions are intentionally pure (no I/O, no uuid, no clock) so the
coalescing contract can be unit-tested in isolation.
"""

from __future__ import annotations

from typing import Any

# Sentinel for "no document_id on the item" — callers substitute a fresh uuid so
# such items are never merged with anything.
NUL = "\x00"


def effective_mode(item: dict[str, Any]) -> str:
    """Return the item's update_mode, defaulting an absent/empty value to replace."""
    return (item.get("update_mode") or "replace").lower()


def make_coalesce_key(namespace: str, bank: str, document_id: str) -> str:
    """Build the per-document coalescing key. NUL-separated so a namespace, bank,
    or doc id containing the others' delimiter can't collide."""
    return f"{namespace}{NUL}{bank}{NUL}{document_id}"


def reduce(older: dict[str, Any], newer: dict[str, Any]) -> dict[str, Any]:
    """Fold ``newer`` (the more recent retain) into ``older`` (the one already
    pending for the same coalesce_key) and return the single item to keep.

    ``older`` and ``newer`` must both be present; the caller handles the
    "nothing pending yet" case by storing ``newer`` verbatim.
    """
    if effective_mode(newer) == "replace":
        # Full snapshot supersedes anything older — keep only the new one.
        return dict(newer)

    # newer is an append: newest metadata/tags/context/timestamp win, content grows.
    result = dict(newer)
    result["content"] = f"{older['content']}\n{newer['content']}"

    if effective_mode(older) == "replace":
        # Fold the append into a pending replace; the combined op stays a replace.
        # Preserve older's literal update_mode value (may be "replace" or absent).
        if "update_mode" in older:
            result["update_mode"] = older["update_mode"]
        else:
            result.pop("update_mode", None)
    # else append-onto-append: result already carries newer's "append" mode.

    return result
