"""Hard invariant checkers for multi-agent work queue fault runs."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from agent_queue.lab.adapters import (
    GENESIS_HASH,
    TERMINAL_STATUSES,
    AuditEntry,
    CommitRecord,
    QueueAdapter,
    TaskRecord,
    compute_audit_hash,
)

INVARIANT_NAMES = (
    "no_double_commit",
    "no_lost_tasks",
    "no_stale_overwrite",
    "intact_audit_chain",
)


@dataclass(frozen=True)
class InvariantResult:
    name: str
    passed: bool
    detail: str
    violations: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "passed": self.passed,
            "detail": self.detail,
            "violations": list(self.violations),
        }


def check_no_double_commit(commits: Sequence[CommitRecord]) -> InvariantResult:
    """At most one committed result per idempotency key and per task."""
    seen_idem: dict[str, CommitRecord] = {}
    seen_task: dict[str, CommitRecord] = {}
    violations: list[str] = []
    for c in commits:
        if c.idempotency_key in seen_idem:
            prev = seen_idem[c.idempotency_key]
            violations.append(
                f"duplicate commit for {c.idempotency_key}: "
                f"seq {prev.commit_seq} ({prev.worker_id}) and seq {c.commit_seq} ({c.worker_id})"
            )
        else:
            seen_idem[c.idempotency_key] = c
        if c.task_id in seen_task:
            prev_t = seen_task[c.task_id]
            if prev_t.commit_seq != c.commit_seq and c.idempotency_key != prev_t.idempotency_key:
                violations.append(
                    f"multiple commits for task {c.task_id}: "
                    f"seq {prev_t.commit_seq} and seq {c.commit_seq}"
                )
        else:
            seen_task[c.task_id] = c

    passed = not violations
    detail = (
        f"{len(commits)} unique commits verified"
        if passed
        else f"{len(violations)} duplicate commit(s) detected"
    )
    return InvariantResult("no_double_commit", passed, detail, tuple(violations))


def check_no_lost_tasks(
    tasks: Sequence[TaskRecord], enqueued_ids: Sequence[str]
) -> InvariantResult:
    """Every enqueued task must reach a terminal state (completed or dead_lettered)."""
    by_id = {t.task_id: t for t in tasks}
    violations: list[str] = []
    for tid in enqueued_ids:
        rec = by_id.get(tid)
        if rec is None:
            violations.append(f"task {tid} missing from store")
        elif rec.status not in TERMINAL_STATUSES:
            violations.append(f"task {tid} stuck in non-terminal state '{rec.status}'")
    passed = not violations
    detail = (
        f"all {len(enqueued_ids)} enqueued tasks reached terminal state"
        if passed
        else f"{len(violations)} task(s) lost or non-terminal"
    )
    return InvariantResult("no_lost_tasks", passed, detail, tuple(violations))


def check_no_stale_overwrite(
    commits: Sequence[CommitRecord], tasks: Sequence[TaskRecord]
) -> InvariantResult:
    """Fencing token on every accepted write must be strictly monotonic and current."""
    current_tokens = {t.task_id: t.fencing_token for t in tasks}
    highest_committed: dict[str, int] = {}
    violations: list[str] = []

    for c in commits:
        if c.fencing_token <= 0:
            violations.append(
                f"task {c.task_id} committed with non-positive token {c.fencing_token}"
            )
        prev = highest_committed.get(c.task_id)
        if prev is not None and c.fencing_token <= prev:
            violations.append(
                f"stale overwrite on {c.task_id}: token {c.fencing_token} <= prior {prev}"
            )
        highest_committed[c.task_id] = max(prev or 0, c.fencing_token)
        task_tok = current_tokens.get(c.task_id, 0)
        if c.fencing_token < task_tok:
            violations.append(
                f"stale token write on {c.task_id}: committed token {c.fencing_token} "
                f"< current lease token {task_tok}"
            )

    passed = not violations
    detail = (
        f"{len(commits)} writes verified with monotonic fencing tokens"
        if passed
        else f"{len(violations)} stale overwrite(s) detected"
    )
    return InvariantResult("no_stale_overwrite", passed, detail, tuple(violations))


def check_intact_audit_chain(entries: Sequence[AuditEntry]) -> InvariantResult:
    """SHA-256 hash chain over all queue state transitions must verify cleanly."""
    if not entries:
        return InvariantResult(
            "intact_audit_chain", False, "audit log is empty", ("no audit entries recorded",)
        )

    violations: list[str] = []
    expected_prev = GENESIS_HASH
    for idx, entry in enumerate(entries, start=1):
        if entry.seq != idx:
            violations.append(f"entry {idx} has unexpected seq {entry.seq}")
            break
        if entry.prev_hash != expected_prev:
            violations.append(f"broken prev_hash at seq {entry.seq}: got '{entry.prev_hash[:12]}'")
            break
        expected_hash = compute_audit_hash(
            seq=entry.seq,
            timestamp=entry.timestamp,
            event=entry.event,
            task_id=entry.task_id,
            worker_id=entry.worker_id,
            fencing_token=entry.fencing_token,
            detail=entry.detail,
            prev_hash=entry.prev_hash,
        )
        if entry.entry_hash != expected_hash:
            violations.append(f"hash mismatch at seq {entry.seq}")
            break
        expected_prev = entry.entry_hash

    passed = not violations
    detail = (
        f"{len(entries)} audit records verified (head {expected_prev[:12]})"
        if passed
        else f"audit chain broken: {violations[0]}"
    )
    return InvariantResult("intact_audit_chain", passed, detail, tuple(violations))


def check_all_invariants(
    adapter: QueueAdapter,
    enqueued_ids: Sequence[str],
    *,
    require_terminal: bool = True,
) -> list[InvariantResult]:
    """Run all four hard invariants against an adapter's current state."""
    tasks = adapter.snapshot_tasks()
    commits = adapter.commit_log()
    entries = adapter.audit_log()
    no_lost = (
        check_no_lost_tasks(tasks, enqueued_ids)
        if require_terminal
        else InvariantResult(
            "no_lost_tasks",
            all(tid in {t.task_id for t in tasks} for tid in enqueued_ids),
            "in-flight check",
        )
    )
    return [
        check_no_double_commit(commits),
        no_lost,
        check_no_stale_overwrite(commits, tasks),
        check_intact_audit_chain(entries),
    ]
