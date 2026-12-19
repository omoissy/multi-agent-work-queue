"""Tests for the seeded crash-and-replay fault-injection lab."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from agent_queue.cli import main as cli_main
from agent_queue.clock import Clock, FakeClock
from agent_queue.lab.adapters import (
    AuditEntry,
    CommitRecord,
    CompleteResult,
    LeaseClaim,
    QueueAdapter,
    SQLiteLeaseQueue,
    TaskRecord,
)
from agent_queue.lab.faults import SCENARIO_ORDER
from agent_queue.lab.invariants import (
    INVARIANT_NAMES,
    check_intact_audit_chain,
    check_no_double_commit,
    check_no_lost_tasks,
    check_no_stale_overwrite,
)
from agent_queue.lab.replay import read_trace_jsonl, verify_replay, write_trace_jsonl
from agent_queue.lab.runner import (
    export_dashboard_json,
    format_ascii_matrix,
    run_matrix,
    run_scenario,
)


@pytest.mark.parametrize("scenario_id", SCENARIO_ORDER)
def test_hardened_passes_all_scenarios_across_seeds(scenario_id: str) -> None:
    for seed in range(5):
        res = run_scenario("sqlite_lease", scenario_id, seed)
        assert res.passed, f"sqlite_lease failed {scenario_id} seed={seed}: {res.invariants}"
        assert all(inv.passed for inv in res.invariants)
        assert res.faults_injected >= 1


@pytest.mark.parametrize("scenario_id", SCENARIO_ORDER)
def test_naive_fails_all_fault_scenarios(scenario_id: str) -> None:
    res = run_scenario("naive_unfenced", scenario_id, 0)
    assert not res.passed
    failed_names = {inv.name for inv in res.invariants if not inv.passed}
    assert "intact_audit_chain" in failed_names
    if scenario_id == "poison_pill_retry_storm":
        assert "no_lost_tasks" in failed_names
    else:
        assert "no_double_commit" in failed_names


def test_deterministic_replay_identical_state_hash(tmp_path: Path) -> None:
    for adapter in ("sqlite_lease", "naive_unfenced"):
        for scenario_id in SCENARIO_ORDER:
            r1 = run_scenario(adapter, scenario_id, 7)
            r2 = run_scenario(adapter, scenario_id, 7)
            ok, msg = verify_replay(r1.state_hash, len(r1.steps), r2)
            assert ok, msg
            assert r1.state_hash == r2.state_hash

            trace_file = tmp_path / f"{adapter}_{scenario_id}.jsonl"
            write_trace_jsonl(r1, trace_file)
            loaded = read_trace_jsonl(trace_file)
            assert loaded["header"]["state_hash"] == r1.state_hash
            assert len(loaded["steps"]) == len(r1.steps)
            assert loaded["summary"]["passed"] == r1.passed

            bad_ok, _ = verify_replay("0" * 64, len(r1.steps), r2)
            assert not bad_ok


def test_audit_chain_detects_tampering() -> None:
    clock = FakeClock(start=500.0)
    q = SQLiteLeaseQueue(":memory:", clock=clock)
    try:
        q.enqueue("t-1", {"x": 1})
        c = q.claim("w-1", 5.0)
        assert c is not None
        q.complete("t-1", "w-1", c.fencing_token, {"ok": True})
        entries = q.audit_log()
        assert check_intact_audit_chain(entries).passed

        tampered = list(entries)
        tampered[1] = replace(tampered[1], event="forged_event")
        res = check_intact_audit_chain(tampered)
        assert not res.passed
    finally:
        q.close()


def test_invariant_unit_checks() -> None:
    c1 = CommitRecord(1, "t-1", "idem:t-1", "w-1", 2, "abc", 100.0)
    c2 = CommitRecord(2, "t-1", "idem:t-1", "w-2", 1, "def", 101.0)
    assert not check_no_double_commit([c1, c2]).passed

    t_done = TaskRecord("t-1", {}, "idem:t-1", "completed", "w-1", 2, None, 2, 3, {}, None)
    t_open = TaskRecord("t-2", {}, "idem:t-2", "claimed", "w-2", 3, 105.0, 1, 3, None, None)
    assert not check_no_lost_tasks([t_done, t_open], ["t-1", "t-2"]).passed
    assert not check_no_stale_overwrite([c1, c2], [t_done]).passed


def test_sqlite_file_backed_wal_mode(tmp_path: Path) -> None:
    db_file = tmp_path / "queue.db"
    clock = FakeClock(start=100.0)
    q = SQLiteLeaseQueue(db_file, clock=clock)
    try:
        q.enqueue("disk-1", {"v": 42})
        claim = q.claim("w-disk", 3.0)
        assert claim is not None
        res = q.complete("disk-1", "w-disk", claim.fencing_token, {"done": True})
        assert res.outcome == "accepted"
        assert check_intact_audit_chain(q.audit_log()).passed
    finally:
        q.close()
    assert db_file.exists()


def test_custom_pluggable_adapter_runs_in_lab() -> None:
    class DelegatingCustomQueue:
        """Minimal wrapper demonstrating how any external queue plugs into the lab."""

        def __init__(self, clock: Clock) -> None:
            self._inner = SQLiteLeaseQueue(":memory:", clock=clock)

        @property
        def name(self) -> str:
            return "custom_queue"

        def enqueue(
            self,
            task_id: str,
            payload: dict[str, Any],
            *,
            idempotency_key: str | None = None,
            max_retries: int = 3,
        ) -> TaskRecord:
            return self._inner.enqueue(
                task_id, payload, idempotency_key=idempotency_key, max_retries=max_retries
            )

        def claim(self, worker_id: str, lease_ttl: float) -> LeaseClaim | None:
            return self._inner.claim(worker_id, lease_ttl)

        def complete(
            self,
            task_id: str,
            worker_id: str,
            fencing_token: int,
            result: dict[str, Any],
            *,
            idempotency_key: str | None = None,
        ) -> CompleteResult:
            return self._inner.complete(
                task_id, worker_id, fencing_token, result, idempotency_key=idempotency_key
            )

        def fail(self, task_id: str, worker_id: str, fencing_token: int, error: str) -> str:
            return self._inner.fail(task_id, worker_id, fencing_token, error)

        def snapshot_tasks(self) -> list[TaskRecord]:
            return self._inner.snapshot_tasks()

        def commit_log(self) -> list[CommitRecord]:
            return self._inner.commit_log()

        def audit_log(self) -> list[AuditEntry]:
            return self._inner.audit_log()

        def close(self) -> None:
            self._inner.close()

    def factory(clock: Clock) -> QueueAdapter:
        return DelegatingCustomQueue(clock)

    res = run_scenario(factory, "lease_expiry_zombie", seed=3)
    assert res.adapter == "custom_queue"
    assert res.passed


def test_matrix_export_and_cli(tmp_path: Path) -> None:
    traces_dir = tmp_path / "traces"
    json_out = tmp_path / "lab_results.json"

    rc = cli_main(
        ["lab", "run", "--seeds", "3", "--out", str(traces_dir), "--json-out", str(json_out)]
    )
    assert rc == 0
    assert json_out.exists()
    data = json.loads(json_out.read_text(encoding="utf-8"))
    assert data["total_runs"] == 3 * len(SCENARIO_ORDER) * 2
    assert data["adapter_totals"]["sqlite_lease"]["pass_rate"] == 100.0
    assert data["adapter_totals"]["naive_unfenced"]["pass_rate"] == 0.0
    assert data["replay_verified"] is True
    assert list(data["invariants"]) == list(INVARIANT_NAMES)

    sample_trace = traces_dir / "sqlite_lease__lease_expiry_zombie__seed0.jsonl"
    assert sample_trace.exists()
    assert cli_main(["lab", "replay", str(sample_trace)]) == 0
    assert cli_main(["lab", "replay", "--verify-all", "--seed", "2"]) == 0

    summary = run_matrix(seeds=2)
    ascii_out = format_ascii_matrix(summary)
    assert "sqlite_lease" in ascii_out
    assert "naive_unfenced" in ascii_out
    export_dashboard_json(summary, tmp_path / "mini.json")
    assert (tmp_path / "mini.json").exists()
