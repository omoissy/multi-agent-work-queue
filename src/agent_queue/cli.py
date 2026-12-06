"""Command line entry point: ``agent-queue demo`` and ``agent-queue verify-log``."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from agent_queue.audit import verify_file
from agent_queue.llm import llm_from_env
from agent_queue.report import console_summary, markdown_report
from agent_queue.runner import AGENT_STAGES, RunConfig, run_pipeline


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

    verify = sub.add_parser("verify-log", help="check an audit log's hash chain")
    verify.add_argument("path", type=Path)

    args = parser.parse_args(argv)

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
