"""A worker agent: claim, process, hand off, with backoff on conflicts."""

from __future__ import annotations

import contextlib
import threading
from collections.abc import Mapping, Sequence

from agent_queue.backoff import Backoff
from agent_queue.clock import Clock
from agent_queue.errors import ConflictError, HandoffRejected, LeaseLostError, PermanentError
from agent_queue.faults import CRASH, LOSE_ACK, STALL, AckLost, FaultPlan, SimulatedCrash
from agent_queue.models import Claim
from agent_queue.stages import STAGES, Handler, StageOutcome
from agent_queue.store import FileQueueStore


class Agent:
    def __init__(
        self,
        name: str,
        store: FileQueueStore,
        handlers: Mapping[str, Handler],
        stages: Sequence[str],
        *,
        clock: Clock | None = None,
        ttl: float = 30.0,
        backoff: Backoff | None = None,
        faults: FaultPlan | None = None,
        work_delay: float = 0.0,
        restart_delay: float = 0.1,
        poll_interval: float = 0.01,
        max_claim_attempts: int = 8,
    ) -> None:
        self.name = name
        self.store = store
        self.handlers = handlers
        # Drain order: later stages first, so work already in flight finishes before new work.
        self.stages = sorted(stages, key=STAGES.index, reverse=True)
        self.clock = clock or store.clock
        self.ttl = ttl
        self.backoff = backoff or Backoff()
        self.faults = faults or FaultPlan()
        self.work_delay = work_delay
        self.restart_delay = restart_delay
        self.poll_interval = poll_interval
        self.max_claim_attempts = max_claim_attempts

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            if not self.step():
                self.clock.sleep(self.poll_interval)

    def step(self) -> bool:
        """Try to claim and process one item. Returns False when nothing was claimable."""
        claim = self._claim_next()
        if claim is None:
            return False
        item = claim.item
        fault = self.faults.take(item.id, item.stage)
        try:
            if fault == CRASH:
                raise SimulatedCrash
            self.clock.sleep(self.work_delay)
            outcome = self.handlers[item.stage](item)
            if fault == STALL:
                self.clock.sleep(self.ttl * 1.6)
            self._commit(claim, outcome, fault)
        except SimulatedCrash:
            self.store.log_event(self.name, "agent_crash", item.id, stage=item.stage)
            self.clock.sleep(self.restart_delay)
        except LeaseLostError:
            pass  # already audited by the store; another agent owns the item now
        except (PermanentError, HandoffRejected) as exc:
            # A handler that names an illegal next stage will do it again on retry.
            self._fail(claim, str(exc), permanent=True)
        except Exception as exc:
            self._fail(claim, f"{type(exc).__name__}: {exc}")
        return True

    def _claim_next(self) -> Claim | None:
        for attempt in range(self.max_claim_attempts):
            candidates = self.store.claimable(self.stages)
            if not candidates:
                return None
            target = candidates[0]
            try:
                return self.store.claim(target.id, self.name, target.version, self.ttl)
            except ConflictError:
                self.clock.sleep(self.backoff.delay(attempt))
        return None

    def _commit(self, claim: Claim, outcome: StageOutcome, fault: str | None) -> None:
        for attempt in range(3):
            try:
                self.store.complete(
                    claim.item.id,
                    claim.token,
                    self.name,
                    outcome.result,
                    outcome.next_stage,
                    feedback=outcome.feedback,
                    rework=outcome.rework,
                )
                if fault == LOSE_ACK and attempt == 0:
                    raise AckLost
                return
            except AckLost:
                self.store.log_event(self.name, "ack_lost", claim.item.id)
                self.clock.sleep(self.backoff.delay(attempt))

    def _fail(self, claim: Claim, error: str, permanent: bool = False) -> None:
        with contextlib.suppress(LeaseLostError):
            self.store.fail(
                claim.item.id,
                claim.token,
                self.name,
                error,
                permanent=permanent,
                retry_delay=self.backoff.delay(claim.item.attempts),
            )
