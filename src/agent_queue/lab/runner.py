"""Multi-seed fault-injection runner, ASCII matrix formatter, and dashboard exporter."""

from __future__ import annotations

import json
import random
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent_queue.clock import Clock, FakeClock
from agent_queue.lab.adapters import NaiveUnfencedQueue, QueueAdapter, SQLiteLeaseQueue
from agent_queue.lab.faults import SCENARIO_ORDER, SCENARIOS
from agent_queue.lab.invariants import INVARIANT_NAMES
from agent_queue.lab.replay import RunResult, TraceRecorder, verify_replay, write_trace_jsonl

AdapterFactory = Callable[[Clock], QueueAdapter]


def _make_sqlite_lease(clock: Clock) -> QueueAdapter:
    return SQLiteLeaseQueue(":memory:", clock=clock)


def _make_naive_unfenced(clock: Clock) -> QueueAdapter:
    return NaiveUnfencedQueue(clock=clock)


ADAPTER_FACTORIES: dict[str, AdapterFactory] = {
    "sqlite_lease": _make_sqlite_lease,
    "naive_unfenced": _make_naive_unfenced,
}


@dataclass(frozen=True)
class CellSummary:
    adapter: str
    scenario: str
    runs: int
    passed: int
    failed: int
    invariant_passes: dict[str, int]
    sample_seed: int
    sample_state_hash: str


@dataclass(frozen=True)
class MatrixSummary:
    adapters: tuple[str, ...]
    scenarios: tuple[str, ...]
    seeds: tuple[int, ...]
    results: tuple[RunResult, ...]
    cells: dict[tuple[str, str], CellSummary]
    sample_traces: dict[tuple[str, str], RunResult]
    replay_verified: bool
    replay_checks: int


def run_scenario(
    adapter_or_factory: str | AdapterFactory,
    scenario_id: str,
    seed: int,
) -> RunResult:
    """Execute one deterministic (adapter, scenario, seed) fault run."""
    if scenario_id not in SCENARIOS:
        raise ValueError(f"Unknown scenario '{scenario_id}'. Valid: {list(SCENARIO_ORDER)}")
    factory = (
        ADAPTER_FACTORIES[adapter_or_factory]
        if isinstance(adapter_or_factory, str)
        else adapter_or_factory
    )
    clock = FakeClock(start=1_000.0)
    rng = random.Random(seed)
    adapter = factory(clock)
    try:
        recorder = TraceRecorder(adapter, clock)
        SCENARIOS[scenario_id].run(adapter, clock, rng, recorder)
        return recorder.finalize(scenario=scenario_id, seed=seed)
    finally:
        adapter.close()


def run_matrix(
    seeds: Sequence[int] | int = 20,
    *,
    adapters: Sequence[str] | None = None,
    scenarios: Sequence[str] | None = None,
    trace_out_dir: Path | None = None,
    verify_determinism: bool = True,
) -> MatrixSummary:
    """Run all selected adapters across all selected fault scenarios and seeds."""
    seed_list = tuple(range(seeds)) if isinstance(seeds, int) else tuple(seeds)
    adapter_list = tuple(adapters) if adapters is not None else tuple(ADAPTER_FACTORIES.keys())
    scenario_list = tuple(scenarios) if scenarios is not None else SCENARIO_ORDER

    all_results: list[RunResult] = []
    cells: dict[tuple[str, str], CellSummary] = {}
    sample_traces: dict[tuple[str, str], RunResult] = {}

    for adapter_name in adapter_list:
        for scenario_id in scenario_list:
            cell_runs: list[RunResult] = []
            inv_counts = {name: 0 for name in INVARIANT_NAMES}
            for seed in seed_list:
                res = run_scenario(adapter_name, scenario_id, seed)
                cell_runs.append(res)
                all_results.append(res)
                for inv in res.invariants:
                    if inv.passed:
                        inv_counts[inv.name] += 1

            sample = cell_runs[0]
            sample_traces[(adapter_name, scenario_id)] = sample
            if trace_out_dir is not None:
                trace_path = (
                    trace_out_dir / f"{adapter_name}__{scenario_id}__seed{sample.seed}.jsonl"
                )
                write_trace_jsonl(sample, trace_path)

            passed_n = sum(1 for r in cell_runs if r.passed)
            cells[(adapter_name, scenario_id)] = CellSummary(
                adapter=adapter_name,
                scenario=scenario_id,
                runs=len(cell_runs),
                passed=passed_n,
                failed=len(cell_runs) - passed_n,
                invariant_passes=inv_counts,
                sample_seed=sample.seed,
                sample_state_hash=sample.state_hash,
            )

    replay_ok = True
    replay_checks = 0
    if verify_determinism:
        for (adapter_name, scenario_id), sample in sample_traces.items():
            rerun = run_scenario(adapter_name, scenario_id, sample.seed)
            ok, _ = verify_replay(sample.state_hash, len(sample.steps), rerun)
            replay_checks += 1
            if not ok:
                replay_ok = False

    return MatrixSummary(
        adapters=adapter_list,
        scenarios=scenario_list,
        seeds=seed_list,
        results=tuple(all_results),
        cells=cells,
        sample_traces=sample_traces,
        replay_verified=replay_ok,
        replay_checks=replay_checks,
    )


def format_ascii_matrix(summary: MatrixSummary) -> str:
    """Format a compact terminal pass/fail matrix comparing adapters."""
    lines: list[str] = [
        "=== Multi-Agent Work Queue — Seeded Crash & Replay Fault Lab ===",
        f"Seeds per scenario: {len(summary.seeds)}  |  "
        f"Total runs: {len(summary.results)}  |  "
        f"Deterministic replay verified: "
        f"{'YES' if summary.replay_verified else 'NO'} "
        f"({summary.replay_checks}/{summary.replay_checks})",
        "",
    ]

    header_adapters = "  ".join(f"{a:<18}" for a in summary.adapters)
    lines.append(f"{'Fault Scenario':<32}  {header_adapters}")
    lines.append("-" * (34 + 20 * len(summary.adapters)))

    for sc_id in summary.scenarios:
        cols: list[str] = []
        for ad in summary.adapters:
            cell = summary.cells[(ad, sc_id)]
            pct = (100.0 * cell.passed / cell.runs) if cell.runs else 0.0
            tag = "PASS" if cell.passed == cell.runs else "FAIL"
            cols.append(f"{tag} {cell.passed:>2}/{cell.runs:<2} ({pct:5.1f}%) ")
        lines.append(f"{sc_id:<32}  " + "  ".join(cols))

    lines.append("-" * (34 + 20 * len(summary.adapters)))
    total_cols: list[str] = []
    for ad in summary.adapters:
        ad_runs = [r for r in summary.results if r.adapter == ad]
        ad_pass = sum(1 for r in ad_runs if r.passed)
        pct = (100.0 * ad_pass / len(ad_runs)) if ad_runs else 0.0
        total_cols.append(f"ALL  {ad_pass:>3}/{len(ad_runs):<3} ({pct:5.1f}%)")
    lines.append(f"{'TOTAL':<32}  " + "  ".join(total_cols))
    return "\n".join(lines)


def export_dashboard_json(summary: MatrixSummary, out_path: Path) -> None:
    """Export complete verified matrix + interactive sample traces for docs/index.html."""
    out_path.parent.mkdir(parents=True, exist_ok=True)

    adapter_totals: dict[str, dict[str, Any]] = {}
    for ad in summary.adapters:
        ad_runs = [r for r in summary.results if r.adapter == ad]
        passed = sum(1 for r in ad_runs if r.passed)
        inv_totals = {name: 0 for name in INVARIANT_NAMES}
        for r in ad_runs:
            for inv in r.invariants:
                if inv.passed:
                    inv_totals[inv.name] += 1
        adapter_totals[ad] = {
            "runs": len(ad_runs),
            "passed": passed,
            "failed": len(ad_runs) - passed,
            "pass_rate": round(100.0 * passed / len(ad_runs), 2) if ad_runs else 0.0,
            "stale_writes_rejected": sum(r.stale_writes_rejected for r in ad_runs),
            "duplicates_ignored": sum(r.duplicates_ignored for r in ad_runs),
            "faults_injected": sum(r.faults_injected for r in ad_runs),
            "invariant_passes": inv_totals,
        }

    matrix_rows: list[dict[str, Any]] = []
    for sc_id in summary.scenarios:
        sc = SCENARIOS[sc_id]
        row_adapters: dict[str, Any] = {}
        for ad in summary.adapters:
            cell = summary.cells[(ad, sc_id)]
            row_adapters[ad] = {
                "runs": cell.runs,
                "passed": cell.passed,
                "failed": cell.failed,
                "pass_rate": round(100.0 * cell.passed / cell.runs, 2) if cell.runs else 0.0,
                "invariant_passes": cell.invariant_passes,
                "sample_seed": cell.sample_seed,
                "sample_state_hash": cell.sample_state_hash,
            }
        matrix_rows.append(
            {
                "id": sc.id,
                "title": sc.title,
                "category": sc.category,
                "summary": sc.summary,
                "failure_mechanism": sc.failure_mechanism,
                "adapters": row_adapters,
            }
        )

    traces: dict[str, dict[str, Any]] = {}
    for sc_id in summary.scenarios:
        traces[sc_id] = {}
        for ad in summary.adapters:
            traces[sc_id][ad] = summary.sample_traces[(ad, sc_id)].to_trace_dict()

    payload = {
        "schema_version": "1.0",
        "seeds_per_scenario": len(summary.seeds),
        "seed_range": [summary.seeds[0], summary.seeds[-1]] if summary.seeds else [],
        "total_runs": len(summary.results),
        "adapters": list(summary.adapters),
        "invariants": list(INVARIANT_NAMES),
        "replay_verified": summary.replay_verified,
        "replay_checks": summary.replay_checks,
        "adapter_totals": adapter_totals,
        "matrix": matrix_rows,
        "traces": traces,
    }
    out_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
