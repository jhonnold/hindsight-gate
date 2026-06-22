"""Unit tests for the coalescing reducer — the gate's correctness contract.

Run from mcp/hindsight-gate/:  python -m pytest tests/test_reducer.py
(or plainly:                   python -m tests.test_reducer)
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.reducer import effective_mode, make_coalesce_key, reduce


def _append(content, **kw):
    return {"content": content, "document_id": "d1", "update_mode": "append", **kw}


def _replace(content, **kw):
    return {"content": content, "document_id": "d1", "update_mode": "replace", **kw}


def test_append_plus_append_merges_with_single_newline():
    """Two coalesced appends == two sequential server appends (join is '\\n')."""
    merged = reduce(_append("A"), _append("B"))
    assert merged["content"] == "A\nB"
    assert effective_mode(merged) == "append"

    # Byte-identical to two sequential server-side appends onto existing text X:
    #   append A -> "X\nA" ; append B -> "X\nA\nB"
    # Coalesced: one append of "A\nB" onto X -> "X" + "\n" + "A\nB" = "X\nA\nB".
    existing = "X"
    sequential = existing + "\n" + "A"
    sequential = sequential + "\n" + "B"
    coalesced = existing + "\n" + merged["content"]
    assert coalesced == sequential == "X\nA\nB"


def test_append_chain_of_three():
    step1 = reduce(_append("A"), _append("B"))
    step2 = reduce(step1, _append("C"))
    assert step2["content"] == "A\nB\nC"
    assert effective_mode(step2) == "append"


def test_replace_supersedes_pending_append():
    merged = reduce(_append("old exchange"), _replace("FULL SNAPSHOT"))
    assert merged["content"] == "FULL SNAPSHOT"
    assert effective_mode(merged) == "replace"


def test_replace_plus_replace_keeps_latest():
    merged = reduce(_replace("transcript turns 1-3"), _replace("transcript turns 1-6"))
    assert merged["content"] == "transcript turns 1-6"
    assert effective_mode(merged) == "replace"


def test_newest_metadata_and_tags_win_on_merge():
    older = _append("A", metadata={"message_count": "2"}, tags=["old"])
    newer = _append("B", metadata={"message_count": "4"}, tags=["new"])
    merged = reduce(older, newer)
    assert merged["metadata"] == {"message_count": "4"}
    assert merged["tags"] == ["new"]
    assert merged["content"] == "A\nB"


def test_missing_update_mode_treated_as_replace():
    # Incoming with no update_mode supersedes (Hindsight's default is replace).
    older = {"content": "A", "document_id": "d1", "update_mode": "append"}
    newer = {"content": "FULL", "document_id": "d1"}  # no update_mode
    merged = reduce(older, newer)
    assert merged["content"] == "FULL"
    assert effective_mode(merged) == "replace"
    # And the stored op carries no update_mode, so it forwards faithfully.
    assert "update_mode" not in merged


def test_append_onto_pending_replace_folds_and_stays_replace():
    # Defensive path — producers never mix modes on one key, but it must be sane.
    older = _replace("SNAPSHOT")
    newer = _append("delta")
    merged = reduce(older, newer)
    assert merged["content"] == "SNAPSHOT\ndelta"
    assert effective_mode(merged) == "replace"


def test_distinct_keys_are_independent():
    k_chat = make_coalesce_key("default", "personal", "chat-123")
    k_other = make_coalesce_key("default", "personal", "chat-456")
    k_bank = make_coalesce_key("default", "work", "chat-123")
    k_ns = make_coalesce_key("other", "personal", "chat-123")
    assert len({k_chat, k_other, k_bank, k_ns}) == 4


def _run():
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    failures = 0
    for t in tests:
        try:
            t()
            print(f"  PASS {t.__name__}")
        except AssertionError as e:
            failures += 1
            print(f"  FAIL {t.__name__}: {e}")
    print(f"\n{len(tests) - failures}/{len(tests)} passed")
    return failures


if __name__ == "__main__":
    sys.exit(1 if _run() else 0)
