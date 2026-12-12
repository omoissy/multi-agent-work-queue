"""One test per multi-agent failure mode, named after the taxonomy in docs/failure-modes.md.

Each test sets up the failure on purpose and checks what the queue does about it.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from agent_queue import (
    Agent,
    ConflictError,
    FakeClock,
    FileQueueStore,
    HandoffRejected,
    LeaseLostError,
)
from agent_queue.runner import AGENT_STAGES, RunConfig, run_pipeline
from agent_queue.stages import STAGES, TRANSITIONS, StageOutcome, make_summarize, uncovered_stages
from conftest import events


@pytest.fixture
def contract_store(tmp_path: Path, clock: FakeClock) -> FileQueueStore:
    return FileQueueStore(tmp_path / "queue", clock=clock, max_attempts=3, transitions=TRANSITIONS)


def _claim(store: FileQueueStore, item_id: str, agent: str, ttl: float = 30):
    item = store.get(item_id)
    assert item is not None
    return store.claim(item_id, agent, item.version, ttl=ttl)


def test_duplicate_work_two_agents_claim_the_same_item(store: FileQueueStore) -> None:
    item = store.enqueue("a-1", "ingest", {})
    store.claim("a-1", "agent-1", item.version, ttl=30)
    with pytest.raises(ConflictError) as err:
        store.claim("a-1", "agent-2", item.version, ttl=30)  # same snapshot, too late
    assert err.value.reason == "stale_version"
    assert len(events(store, "claim")) == 1


def test_abandoned_task_a_crashed_agent_never_returns(
    store: FileQueueStore, clock: FakeClock
) -> None:
    store.enqueue("a-1", "ingest", {})
    _claim(store, "a-1", "agent-1", ttl=5)
    clock.advance(6)
    reclaimed = _claim(store, "a-1", "agent-2")
    assert reclaimed.item.claimed_by == "agent-2"
    assert events(store, "lease_expired_reclaim")[0]["data"]["previous_holder"] == "agent-1"


def test_stale_overwrite_a_slow_agent_finishes_after_takeover(
    store: FileQueueStore, clock: FakeClock
) -> None:
    store.enqueue("a-1", "ingest", {})
    slow = _claim(store, "a-1", "slow", ttl=5)
    clock.advance(6)
    fast = _claim(store, "a-1", "fast")
    store.complete("a-1", fast.token, "fast", {"by": "fast"}, "summarize")
    with pytest.raises(LeaseLostError):
        store.complete("a-1", slow.token, "slow", {"by": "slow"}, "summarize")
    assert store.get("a-1").artifacts["ingest"] == {"by": "fast"}  # type: ignore[union-attr]


def test_step_repetition_a_retry_after_a_lost_acknowledgement(store: FileQueueStore) -> None:
    store.enqueue("a-1", "ingest", {})
    claim = _claim(store, "a-1", "agent-1")
    first = store.complete("a-1", claim.token, "agent-1", {"n": 1}, "summarize")
    again = store.complete("a-1", claim.token, "agent-1", {"n": 2}, "summarize")
    assert again.version == first.version
    assert again.artifacts["ingest"] == {"n": 1}
    assert len(events(store, "handoff")) == 1
    assert len(events(store, "complete_duplicate")) == 1


def test_endless_loop_qa_and_the_writer_never_agree(store: FileQueueStore) -> None:
    store.enqueue("a-1", "qa", {})
    for _ in range(3):
        claim = _claim(store, "a-1", "qa")
        item = store.complete("a-1", claim.token, "qa", {}, "summarize", feedback="no", rework=True)
        if item.status == "dead":
            break
        claim = _claim(store, "a-1", "writer")
        store.complete("a-1", claim.token, "writer", {}, "qa")
    assert item.status == "dead"
    assert item.rework_count == 3


def test_lost_handoff_to_a_stage_that_does_not_exist(contract_store: FileQueueStore) -> None:
    contract_store.enqueue("a-1", "ingest", {})
    claim = _claim(contract_store, "a-1", "agent-1")
    with pytest.raises(HandoffRejected):
        contract_store.complete("a-1", claim.token, "agent-1", {}, "summarise")
    item = contract_store.get("a-1")
    assert item is not None
    # Nothing moved: same stage, still leased to the caller, no artifact written.
    assert (item.stage, item.status, item.claimed_by) == ("ingest", "claimed", "agent-1")
    assert item.artifacts == {}
    assert events(contract_store, "handoff_rejected")[0]["data"]["to_stage"] == "summarise"
    # The holder can still hand off correctly with the same lease.
    done = contract_store.complete("a-1", claim.token, "agent-1", {}, "summarize")
    assert done.stage == "summarize"


@pytest.mark.parametrize(
    ("stage", "bad_next"),
    [("summarize", "publish"), ("summarize", None), ("ingest", "qa"), ("publish", "ingest")],
)
def test_skipped_verification_work_cannot_bypass_qa(
    contract_store: FileQueueStore, stage: str, bad_next: str | None
) -> None:
    contract_store.enqueue("a-1", stage, {})
    claim = _claim(contract_store, "a-1", "agent-1")
    with pytest.raises(HandoffRejected):
        contract_store.complete("a-1", claim.token, "agent-1", {}, bad_next)
    assert contract_store.get("a-1").status == "claimed"  # type: ignore[union-attr]


def test_an_agent_that_hands_off_illegally_dead_letters_the_item_once(
    contract_store: FileQueueStore, clock: FakeClock
) -> None:
    contract_store.enqueue("a-1", "summarize", {})

    def skip_qa(item):
        return StageOutcome({"summary": "x"}, "publish")

    agent = Agent("agent-1", contract_store, {"summarize": skip_qa}, ["summarize"], clock=clock)
    assert agent.step()
    item = contract_store.get("a-1")
    assert item is not None and item.status == "dead"
    assert "not allowed" in (item.last_error or "")
    assert not agent.step()  # nothing left to retry


def test_deadlock_no_agent_serves_a_stage() -> None:
    assert uncovered_stages([("a", ("ingest", "summarize")), ("b", ("qa",))]) == ["publish"]
    assert uncovered_stages([("a", STAGES)]) == []
    for n in range(1, len(AGENT_STAGES) + 1):
        assert uncovered_stages(AGENT_STAGES[:n]) == []


def test_runner_refuses_a_pool_that_cannot_finish(tmp_path: Path, monkeypatch) -> None:
    from agent_queue import runner

    monkeypatch.setattr(runner, "AGENT_STAGES", (("only-ingest", ("ingest",)),))
    with pytest.raises(ValueError, match="no agent serves stage"):
        run_pipeline(RunConfig(out_dir=tmp_path / "out", agents=1))


def test_poison_item_keeps_killing_agents(store: FileQueueStore, clock: FakeClock) -> None:
    store.enqueue("a-1", "ingest", {})
    for agent in ("agent-1", "agent-2", "agent-3"):
        _claim(store, "a-1", agent, ttl=1)
        clock.advance(2)  # each holder dies without reporting
    item = store.get("a-1")
    assert item is not None
    with pytest.raises(ConflictError) as err:
        store.claim("a-1", "agent-4", item.version, ttl=1)
    assert err.value.reason == "dead_lettered"
    assert store.get("a-1").status == "dead"  # type: ignore[union-attr]


def test_lost_context_qa_feedback_reaches_the_next_writer(store: FileQueueStore) -> None:
    prompts: list[str] = []

    class RecordingLLM:
        def complete(self, system: str, prompt: str) -> str:
            prompts.append(prompt)
            return json.dumps({"summary": "s" * 50, "key_terms": ["a", "b", "c"]})

    store.enqueue("a-1", "qa", {})
    claim = _claim(store, "a-1", "qa")
    store.complete("a-1", claim.token, "qa", {}, "summarize", feedback="add key terms", rework=True)
    item = store.get("a-1")
    assert item is not None
    item.artifacts["ingest"] = {"abstract": "an abstract"}
    make_summarize(RecordingLLM())(item)
    assert "REVISION FEEDBACK: add key terms" in prompts[0]


def test_unverifiable_history_an_edited_audit_record(store: FileQueueStore) -> None:
    store.enqueue("a-1", "ingest", {})
    claim = _claim(store, "a-1", "agent-1")
    store.complete("a-1", claim.token, "agent-1", {}, "summarize")
    assert store.audit.verify().ok
    path = store.root / "audit.jsonl"
    lines = path.read_text(encoding="utf-8").splitlines()
    lines[1] = lines[1].replace("agent-1", "agent-9")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    assert not store.audit.verify().ok


def test_end_to_end_run_with_the_contract_finishes_every_item(tmp_path: Path) -> None:
    summary = run_pipeline(RunConfig(out_dir=tmp_path / "out", agents=4, ttl=0.6, faults=True))
    assert summary["unfinished"] == 0
    assert summary["events"].get("handoff_rejected", 0) == 0
    assert summary["log_ok"]
