from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from agent_queue import FileQueueStore, HandoffRejected, Item, QueueError
from agent_queue.stages import STAGES, TRANSITIONS


def _run_stage(store: FileQueueStore, item_id: str, agent: str, nxt: str | None, **kw: Any) -> Item:
    item = store.require(item_id)
    claim = store.claim(item_id, agent, item.version, ttl=30)
    return store.complete(item_id, claim.token, agent, {"by": agent}, nxt, **kw)


def test_item_moves_through_every_stage_in_order(store: FileQueueStore) -> None:
    store.enqueue("a-1", STAGES[0], {})
    for n in range(len(STAGES)):
        nxt = STAGES[n + 1] if n + 1 < len(STAGES) else None
        item = _run_stage(store, "a-1", f"agent-{n}", nxt)
        assert item.status == ("pending" if nxt else "done")
    assert set(item.artifacts) == set(STAGES)
    assert [t["stage"] for t in item.trail] == list(STAGES)
    assert [t["agent"] for t in item.trail] == [f"agent-{n}" for n in range(len(STAGES))]
    assert item.attempts == 0 and item.claimed_by is None


def test_qa_can_send_work_back_with_feedback_then_dead_letters(store: FileQueueStore) -> None:
    store.enqueue("a-1", "qa", {})
    item = _run_stage(store, "a-1", "qa-agent", "summarize", feedback="needs terms", rework=True)
    assert (item.stage, item.rework_count, item.feedback) == ("summarize", 1, "needs terms")

    _run_stage(store, "a-1", "writer", "qa")
    item = _run_stage(store, "a-1", "qa-agent", "summarize", feedback="still bad", rework=True)
    assert item.rework_count == 2 and item.status == "pending"

    _run_stage(store, "a-1", "writer", "qa")
    item = _run_stage(store, "a-1", "qa-agent", "summarize", feedback="third strike", rework=True)
    assert item.status == "dead"
    assert "rework limit" in (item.last_error or "")


def test_handoff_clears_feedback_and_resets_attempts(store: FileQueueStore) -> None:
    store.enqueue("a-1", "summarize", {})
    item = store.get("a-1")
    assert item is not None
    claim = store.claim("a-1", "w1", item.version, ttl=30)
    store.fail("a-1", claim.token, "w1", "transient", retry_delay=0)
    item = _run_stage(store, "a-1", "w2", "qa")
    assert item.attempts == 0 and item.feedback is None


def test_an_empty_transition_map_is_refused(tmp_path: Path) -> None:
    with pytest.raises(QueueError, match="at least one stage"):
        FileQueueStore(tmp_path / "queue", transitions={})


def test_enqueue_refuses_a_stage_the_map_does_not_name(store: FileQueueStore) -> None:
    with pytest.raises(QueueError, match="unknown stage 'sumarize'"):
        store.enqueue("a-1", "sumarize", {})
    assert store.get("a-1") is None


def test_a_misspelled_handoff_is_rejected_and_the_item_stays_put(store: FileQueueStore) -> None:
    store.enqueue("a-1", "ingest", {})
    with pytest.raises(HandoffRejected):
        _run_stage(store, "a-1", "agent-0", "sumarize")
    assert store.require("a-1").stage == "ingest"
    assert set(TRANSITIONS) == set(STAGES)
