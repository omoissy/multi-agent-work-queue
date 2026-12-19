"""Deterministic trace recording, JSONL serialization, and step-by-step replay verification."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent_queue.clock import FakeClock
from agent_queue.lab.adapters import (
    STATUS_COMPLETED,
    STATUS_DEAD_LETTERED,
    QueueAdapter,
)
from agent_queue.lab.invariants import InvariantResult, check_all_invariants


@dataclass(frozen=True)
class TraceStep:
    step: int
    timestamp: float
    kind: str
    task_id: str
    worker_id: str | None
    fencing_token: int
    outcome: str
    message: str
    detail: dict[str, Any]
    invariants: dict[str, bool]

    def to_dict(self) -> dict[str, Any]:
        return {
            "step": self.step,
            "timestamp": round(self.timestamp, 6),
            "kind": self.kind,
            "task_id": self.task_id,
            "worker_id": self.worker_id,
            "fencing_token": self.fencing_token,
            "outcome": self.outcome,
            "message": self.message,
            "detail": self.detail,
            "invariants": self.invariants,
        }


@dataclass(frozen=True)
class RunResult:
    adapter: str
    scenario: str
    seed: int
    passed: bool
    state_hash: str
    invariants: tuple[InvariantResult, ...]
    steps: tuple[TraceStep, ...]
    tasks_total: int
    tasks_completed: int
    tasks_dead_lettered: int
    faults_injected: int
    stale_writes_rejected: int
    duplicates_ignored: int

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "adapter": self.adapter,
            "scenario": self.scenario,
            "seed": self.seed,
            "passed": self.passed,
            "state_hash": self.state_hash,
            "tasks_total": self.tasks_total,
            "tasks_completed": self.tasks_completed,
            "tasks_dead_lettered": self.tasks_dead_lettered,
            "faults_injected": self.faults_injected,
            "stale_writes_rejected": self.stale_writes_rejected,
            "duplicates_ignored": self.duplicates_ignored,
            "invariants": [inv.to_dict() for inv in self.invariants],
        }

    def to_trace_dict(self) -> dict[str, Any]:
        summary = self.to_summary_dict()
        summary["steps"] = [s.to_dict() for s in self.steps]
        return summary


class TraceRecorder:
    """Captures every coordination step and live invariant snapshot for replay."""

    def __init__(self, adapter: QueueAdapter, clock: FakeClock) -> None:
        self._adapter = adapter
        self._clock = clock
        self._enqueued_ids: list[str] = []
        self._steps: list[TraceStep] = []
        self._faults_injected = 0
        self._stale_rejected = 0
        self._duplicates_ignored = 0

    @property
    def enqueued_ids(self) -> list[str]:
        return list(self._enqueued_ids)

    def register_task(self, task_id: str) -> None:
        self._enqueued_ids.append(task_id)

    def record(
        self,
        *,
        kind: str,
        task_id: str,
        worker_id: str | None,
        fencing_token: int,
        outcome: str,
        message: str,
        detail: dict[str, Any] | None = None,
        require_terminal: bool = False,
    ) -> TraceStep:
        if kind == "fault":
            self._faults_injected += 1
        if outcome == "stale_rejected":
            self._stale_rejected += 1
        if outcome == "duplicate_ignored":
            self._duplicates_ignored += 1

        inv_results = check_all_invariants(
            self._adapter, self._enqueued_ids, require_terminal=require_terminal
        )
        inv_map = {inv.name: inv.passed for inv in inv_results}
        step = TraceStep(
            step=len(self._steps) + 1,
            timestamp=self._clock.now(),
            kind=kind,
            task_id=task_id,
            worker_id=worker_id,
            fencing_token=fencing_token,
            outcome=outcome,
            message=message,
            detail=dict(detail) if detail is not None else {},
            invariants=inv_map,
        )
        self._steps.append(step)
        return step

    def finalize(self, *, scenario: str, seed: int) -> RunResult:
        final_invs = tuple(
            check_all_invariants(self._adapter, self._enqueued_ids, require_terminal=True)
        )
        # Attach final terminal verification step so the UI timeline shows the closing verdict.
        all_ok = all(inv.passed for inv in final_invs)
        self._steps.append(
            TraceStep(
                step=len(self._steps) + 1,
                timestamp=self._clock.now(),
                kind="verify",
                task_id="*",
                worker_id=None,
                fencing_token=0,
                outcome="pass" if all_ok else "fail",
                message=(
                    "All 4 invariants passed at terminal check"
                    if all_ok
                    else "Invariant violation(s) detected: "
                    + ", ".join(inv.name for inv in final_invs if not inv.passed)
                ),
                detail={inv.name: inv.detail for inv in final_invs},
                invariants={inv.name: inv.passed for inv in final_invs},
            )
        )

        tasks = self._adapter.snapshot_tasks()
        completed = sum(1 for t in tasks if t.status == STATUS_COMPLETED)
        dead_lettered = sum(1 for t in tasks if t.status == STATUS_DEAD_LETTERED)

        canonical = {
            "adapter": self._adapter.name,
            "scenario": scenario,
            "seed": seed,
            "steps": [s.to_dict() for s in self._steps],
            "tasks": [
                {
                    "task_id": t.task_id,
                    "status": t.status,
                    "fencing_token": t.fencing_token,
                    "attempts": t.attempts,
                    "result": t.result,
                }
                for t in tasks
            ],
            "invariants": [inv.to_dict() for inv in final_invs],
        }
        state_hash = hashlib.sha256(
            json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        return RunResult(
            adapter=self._adapter.name,
            scenario=scenario,
            seed=seed,
            passed=all_ok,
            state_hash=state_hash,
            invariants=final_invs,
            steps=tuple(self._steps),
            tasks_total=len(self._enqueued_ids),
            tasks_completed=completed,
            tasks_dead_lettered=dead_lettered,
            faults_injected=self._faults_injected,
            stale_writes_rejected=self._stale_rejected,
            duplicates_ignored=self._duplicates_ignored,
        )


def write_trace_jsonl(result: RunResult, path: Path) -> None:
    """Write a RunResult as structured JSONL (header + steps + summary)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    lines: list[str] = [
        json.dumps(
            {
                "type": "header",
                "adapter": result.adapter,
                "scenario": result.scenario,
                "seed": result.seed,
                "state_hash": result.state_hash,
            },
            sort_keys=True,
        )
    ]
    for step in result.steps:
        rec = {"type": "step", **step.to_dict()}
        lines.append(json.dumps(rec, sort_keys=True))
    lines.append(
        json.dumps(
            {"type": "summary", **result.to_summary_dict()},
            sort_keys=True,
        )
    )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def read_trace_jsonl(path: Path) -> dict[str, Any]:
    """Read a JSONL trace file back into header, steps, and summary."""
    header: dict[str, Any] = {}
    steps: list[dict[str, Any]] = []
    summary: dict[str, Any] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        obj: dict[str, Any] = json.loads(line)
        rec_type = obj.get("type")
        if rec_type == "header":
            header = obj
        elif rec_type == "step":
            steps.append(obj)
        elif rec_type == "summary":
            summary = obj
    return {"header": header, "steps": steps, "summary": summary}


def verify_replay(expected_hash: str, expected_steps: int, rerun: RunResult) -> tuple[bool, str]:
    """Compare a deterministic re-execution against a recorded trace."""
    if rerun.state_hash != expected_hash:
        return (
            False,
            f"state_hash mismatch: expected {expected_hash[:16]}, got {rerun.state_hash[:16]}",
        )
    if len(rerun.steps) != expected_steps:
        return (
            False,
            f"step count mismatch: expected {expected_steps}, got {len(rerun.steps)}",
        )
    return (
        True,
        f"IDENTICAL replay verified: state_hash={rerun.state_hash[:16]} "
        f"({len(rerun.steps)} steps, passed={rerun.passed})",
    )
