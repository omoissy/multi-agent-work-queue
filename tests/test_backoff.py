from __future__ import annotations

import random
from collections.abc import Sequence

import pytest

from agent_queue import FakeClock, FileQueueStore, Item
from agent_queue.agent import Agent
from agent_queue.backoff import Backoff
from agent_queue.stages import StageOutcome


def test_backoff_grows_then_caps_and_stays_in_jitter_band() -> None:
    b = Backoff(base=0.1, factor=2, cap=0.5, rng=random.Random(1))
    for attempt in range(8):
        ceiling = b.ceiling(attempt)
        assert ceiling <= 0.5
        assert 0.5 * ceiling <= b.delay(attempt) <= ceiling
    assert b.ceiling(0) < b.ceiling(1) < b.ceiling(2)
    assert b.ceiling(10) == 0.5


def test_same_seed_gives_same_delays() -> None:
    a = [Backoff(rng=random.Random(3)).delay(2) for _ in range(3)]
    assert len(set(a)) == 1


def test_agent_backs_off_after_losing_a_claim(
    store: FileQueueStore, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A rival grabs the item between the agent's read and its claim: it must sleep, retry."""
    for n in range(2):
        store.enqueue(f"a-{n}", "ingest", {})
    handlers = {"ingest": lambda item: StageOutcome({"ok": True}, "summarize")}
    agent = Agent("loser", store, handlers, ["ingest"], clock=clock, ttl=30)

    real_claimable = store.claimable
    state = {"first": True}

    def racy(stages: Sequence[str]) -> list[Item]:
        snapshot = real_claimable(stages)
        if state["first"] and snapshot:
            state["first"] = False
            head = snapshot[0]
            store.claim(head.id, "rival", head.version, ttl=30)  # rival wins the race
        return snapshot

    monkeypatch.setattr(store, "claimable", racy)
    before = clock.now()
    assert agent.step() is True
    assert clock.now() > before  # the agent slept (FakeClock advances on sleep)
    conflicts = [r for r in store.audit.read() if r["event"] == "claim_conflict"]
    assert len(conflicts) == 1
    advanced = [i.id for i in store.list_items() if i.stage == "summarize"]
    assert advanced == ["a-1"]  # fell through to the next item
