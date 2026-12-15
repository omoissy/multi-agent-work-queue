"""Property-based tests: random sequences of store operations keep the queue's guarantees.

Hypothesis drives one store through enqueue, claim, complete, rework, fail, lease expiry,
illegal handoffs, repeated completions and torn audit-log writes, and checks the invariants
after every step. A failing sequence is shrunk to the shortest one that breaks a rule.
"""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from agent_queue import (
    ConflictError,
    FakeClock,
    FileQueueStore,
    HandoffRejected,
    LeaseLostError,
)
from agent_queue.check import illegal_step
from agent_queue.models import CLAIMED, DEAD, DONE, PENDING
from agent_queue.stages import STAGES, TRANSITIONS

IDS = st.sampled_from(["a-0", "a-1"])
AGENTS = st.sampled_from(["agent-1", "agent-2"])
TTL = 30.0


class QueueMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.root = Path(tempfile.mkdtemp())
        self.clock = FakeClock()
        self.store = FileQueueStore(
            self.root, clock=self.clock, max_attempts=3, max_rework=2, transitions=TRANSITIONS
        )
        self.leases: dict[str, tuple[str, str]] = {}  # item id -> (token, agent) we hold
        self.used: dict[str, list[tuple[str, str]]] = {}  # tokens that already completed
        self.versions: dict[str, int] = {}

    def teardown(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    @rule(item_id=IDS)
    def enqueue(self, item_id: str) -> None:
        self.store.enqueue(item_id, STAGES[0], {"n": item_id})

    @rule(item_id=IDS, agent=AGENTS)
    def claim(self, item_id: str, agent: str) -> None:
        item = self.store.get(item_id)
        if item is None:
            return
        try:
            claim = self.store.claim(item_id, agent, item.version, ttl=TTL)
        except ConflictError:
            return
        self.leases[item_id] = (claim.token, agent)

    @rule(item_id=IDS, pick=st.integers(0, 1))
    def complete(self, item_id: str, pick: int) -> None:
        held = self.leases.pop(item_id, None)
        if held is None:
            return
        token, agent = held
        stage = self.store.require(item_id).stage
        options = TRANSITIONS[stage]
        nxt = options[pick % len(options)]
        rework = stage == "qa" and nxt == "summarize"
        try:
            self.store.complete(item_id, token, agent, {"by": agent}, nxt, rework=rework)
        except LeaseLostError:
            return  # the lease expired and someone else took it
        self.used.setdefault(item_id, []).append(held)

    @rule(item_id=IDS, agent=AGENTS, pick=st.integers(0, 1))
    def work_one_stage(self, item_id: str, agent: str, pick: int) -> None:
        """Claim and finish a stage in one go, so runs reach qa, publish and done."""
        self.claim(item_id, agent)
        self.complete(item_id, pick)

    @rule(item_id=IDS)
    def repeat_a_completion(self, item_id: str) -> None:
        if not self.used.get(item_id):
            return
        token, agent = self.used[item_id][-1]
        before = self.store.require(item_id)
        after = self.store.complete(item_id, token, agent, {"by": agent}, None)
        assert (after.stage, after.status, after.version) == (
            before.stage,
            before.status,
            before.version,
        )

    @rule(item_id=IDS)
    def illegal_handoff(self, item_id: str) -> None:
        held = self.leases.get(item_id)
        if held is None:
            return
        token, agent = held
        before = self.store.require(item_id)
        try:
            self.store.complete(item_id, token, agent, {}, "nowhere")
        except HandoffRejected:
            after = self.store.require(item_id)
            assert (after.stage, after.status) == (before.stage, before.status)
        except LeaseLostError:
            self.leases.pop(item_id)
        else:
            raise AssertionError("an illegal handoff was accepted")

    @rule(item_id=IDS, permanent=st.booleans())
    def fail(self, item_id: str, permanent: bool) -> None:
        held = self.leases.pop(item_id, None)
        if held is None:
            return
        token, agent = held
        try:
            self.store.fail(item_id, token, agent, "boom", permanent=permanent)
        except LeaseLostError:
            return

    @rule(seconds=st.sampled_from([1.0, TTL + 1]))
    def time_passes(self, seconds: float) -> None:
        self.clock.advance(seconds)

    @rule(cut=st.integers(1, 40))
    def crash_mid_write(self, cut: int) -> None:
        """A write dies part-way: the log ends in a partial record with no newline."""
        with self.store.audit.path.open("a", encoding="utf-8") as fh:
            fh.write('{"seq":999,"actor":"x","event":"partial-record-cut-short"}'[:cut])
        self.store.log_event("test", "after_crash")

    @invariant()
    def audit_chain_is_intact(self) -> None:
        result = self.store.audit.verify()
        assert result.ok, result
        records = self.store.audit.read()
        assert [r["seq"] for r in records] == list(range(len(records)))

    @invariant()
    def items_are_consistent(self) -> None:
        for item in self.store.list_items():
            assert item.stage in STAGES
            assert item.status in (PENDING, CLAIMED, DONE, DEAD)
            assert (item.status == CLAIMED) == (item.lease_token is not None)
            assert len(set(item.completed_tokens)) == len(item.completed_tokens)
            assert item.version >= self.versions.get(item.id, 0)
            self.versions[item.id] = item.version
            if item.status == DONE:
                assert illegal_step(item.trail) is None, item.trail


QueueMachine.TestCase.settings = settings(max_examples=200, stateful_step_count=50, deadline=None)
test_queue_store_keeps_its_guarantees = QueueMachine.TestCase
