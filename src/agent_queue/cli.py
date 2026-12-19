"""Command line entry point: agent-queue demo, check, verify-log, and lab."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from agent_queue.audit import verify_file
from agent_queue.check import check_run, format_checks
from agent_queue.lab.faults import SCENARIO_ORDER
from agent_queue.lab.replay import read_trace_jsonl, verify_replay
from agent_queue.lab.runner import (
    ADAPTER_FACTORIES,
    export_dashboard_json,
    format_ascii_matrix,
    run_matrix,
    run_scenario,
)
from agent_queue.llm import llm_from_env
from agent_queue.report import console_summary, markdown_report
from agent_queue.runner import AGENT_STAGES, RunConfig, run_pipeline


def _handle_lab(args: argparse.Namespace) -> int:
    if args.lab_command == "run":
        summary = run_matrix(
            seeds=args.seeds,
            trace_out_dir=args.out,
            verify_determinism=True,
        )
        print(format_ascii_matrix(summary))
        if args.json_out is not None:
            export_dashboard_json(summary, args.json_out)
            print(f"Dashboard JSON written to {args.json_out}")
        print(f"Sample traces written to {args.out}")
        hardened_runs = [r for r in summary.results if r.adapter == "sqlite_lease"]
        hardened_ok = all(r.passed for r in hardened_runs)
        return 0 if hardened_ok and summary.replay_verified else 1

    if args.verify_all:
        failures = 0
        checks = 0
        for ad in ADAPTER_FACTORIES:
            for sc in SCENARIO_ORDER:
                first = run_scenario(ad, sc, args.seed)
                second = run_scenario(ad, sc, args.seed)
                ok, msg = verify_replay(first.state_hash, len(first.steps), second)
                checks += 1
                status = "OK" if ok else "MISMATCH"
                print(f"[{status}] {ad:<15} {sc:<30} seed={args.seed}  {msg}")
                if not ok:
                    failures += 1
        print(f"Verified {checks - failures}/{checks} deterministic replays.")
        return 0 if failures == 0 else 1

    if args.trace is not None:
        trace_data = read_trace_jsonl(args.trace)
        header = trace_data["header"]
        adapter_name = str(header["adapter"])
        scenario_id = str(header["scenario"])
        seed = int(header["seed"])
        expected_hash = str(header["state_hash"])
        expected_steps = len(trace_data["steps"])
        rerun = run_scenario(adapter_name, scenario_id, seed)
        ok, msg = verify_replay(expected_hash, expected_steps, rerun)
        print(f"Trace: {args.trace}")
        print(msg)
        for step in rerun.steps:
            tok = f"#{step.fencing_token}" if step.fencing_token else "-"
            worker = step.worker_id or "-"
            print(
                f"  [{step.step:02d}] t={step.timestamp:7.2f}s  {step.kind:<8} "
                f"{worker:<12} {tok:<4} {step.outcome:<18} {step.message}"
            )
        return 0 if ok else 1

    first = run_scenario(args.adapter, args.scenario, args.seed)
    second = run_scenario(args.adapter, args.scenario, args.seed)
    ok, msg = verify_replay(first.state_hash, len(first.steps), second)
    print(f"Scenario: {args.scenario} | Adapter: {args.adapter} | Seed: {args.seed}")
    print(msg)
    for step in first.steps:
        tok = f"#{step.fencing_token}" if step.fencing_token else "-"
        worker = step.worker_id or "-"
        print(
            f"  [{step.step:02d}] t={step.timestamp:7.2f}s  {step.kind:<8} "
            f"{worker:<12} {tok:<4} {step.outcome:<18} {step.message}"
        )
    return 0 if ok else 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="agent-queue", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    demo = sub.add_parser("demo", help="run the sample pipeline with several agents")
    demo.add_argument("--out", type=Path, default=Path("out"))
    demo.add_argument("--agents", type=int, default=4, choices=range(1, len(AGENT_STAGES) + 1))
    demo.add_argument("--ttl", type=float, default=0.6, help="lease length in seconds")
    demo.add_argument("--work-delay", type=float, default=0.03, help="simulated work per task")
    demo.add_argument("--seed", type=int, default=7, help="seed for backoff jitter")
    demo.add_argument("--no-faults", action="store_true", help="skip the scripted failures")

    check = sub.add_parser("check", help="check a finished run's output against its guarantees")
    check.add_argument("out", type=Path, nargs="?", default=Path("out"))
    check.add_argument("--no-faults", action="store_true", help="the run had no scripted faults")

    verify = sub.add_parser("verify-log", help="check an audit log's hash chain")
    verify.add_argument("path", type=Path)

    lab = sub.add_parser("lab", help="seeded crash-and-replay fault-injection test lab")
    lab_sub = lab.add_subparsers(dest="lab_command", required=True)

    lab_run = lab_sub.add_parser("run", help="run multi-seed fault matrix and export results")
    lab_run.add_argument("--seeds", type=int, default=20, help="seeds per fault scenario")
    lab_run.add_argument("--out", type=Path, default=Path("out/lab"), help="trace output dir")
    lab_run.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="optional path to export dashboard JSON (e.g. docs/data/lab_results.json)",
    )

    lab_replay = lab_sub.add_parser(
        "replay", help="replay a saved JSONL trace or re-run a (adapter, scenario, seed)"
    )
    lab_replay.add_argument("trace", type=Path, nargs="?", default=None)
    lab_replay.add_argument(
        "--adapter",
        choices=list(ADAPTER_FACTORIES.keys()),
        default="sqlite_lease",
    )
    lab_replay.add_argument(
        "--scenario",
        choices=list(SCENARIO_ORDER),
        default=SCENARIO_ORDER[0],
    )
    lab_replay.add_argument("--seed", type=int, default=0)
    lab_replay.add_argument(
        "--verify-all",
        action="store_true",
        help="verify deterministic replay across all adapters and fault scenarios",
    )

    args = parser.parse_args(argv)

    if args.command == "lab":
        return _handle_lab(args)

    if args.command == "check":
        checks = check_run(args.out, faults=not args.no_faults)
        print(format_checks(checks))
        return 0 if all(c.ok for c in checks) else 1

    if args.command == "verify-log":
        result = verify_file(args.path)
        if result.ok:
            print(f"OK: {result.records} records, head {result.head}")
            return 0
        print(f"BROKEN at record {result.bad_index}: {result.error}")
        return 1

    cfg = RunConfig(
        out_dir=args.out,
        agents=args.agents,
        ttl=args.ttl,
        work_delay=args.work_delay,
        seed=args.seed,
        faults=not args.no_faults,
        llm=llm_from_env(),
    )
    summary = run_pipeline(cfg)
    report_path = args.out / "report.md"
    report_path.write_text(markdown_report(summary), encoding="utf-8")
    print(console_summary(summary, str(report_path)))
    return 0 if summary["unfinished"] == 0 and summary["log_ok"] else 1
