"""Render the run summary as console text and a Markdown report."""

from __future__ import annotations

from typing import Any

COUNTED = (
    ("claim", "claims granted"),
    ("claim_conflict", "claims rejected (conflict)"),
    ("lease_expired_reclaim", "leases expired and reclaimed"),
    ("stale_completion_rejected", "stale completions rejected"),
    ("complete_duplicate", "duplicate completions ignored"),
    ("handoff", "stage handoffs"),
    ("rework", "QA rework loops"),
    ("retry_scheduled", "retries scheduled"),
    ("agent_crash", "simulated agent crashes"),
    ("ack_lost", "lost acknowledgements"),
    ("dead_letter", "dead-lettered items"),
)


def _count(summary: dict[str, Any], event: str) -> int:
    return int(summary["events"].get(event, 0))


def console_summary(summary: dict[str, Any], report_path: str) -> str:
    lines = [
        "",
        f"agent-queue demo: {summary['agents']} agents, {summary['items']} items, "
        f"lease {summary['ttl']}s, faults {'on' if summary['faults'] else 'off'}",
        f"  finished in {summary['elapsed_seconds']}s: "
        f"{summary['done']} done, {summary['dead']} dead-lettered, "
        f"{summary['unfinished']} unfinished",
    ]
    lines += [f"  {label:<32}{_count(summary, key)}" for key, label in COUNTED]
    for agent, counts in summary["per_agent"].items():
        done = counts.get("handoff", 0) + counts.get("complete", 0) + counts.get("rework", 0)
        lines.append(f"  {agent}: {counts.get('claim', 0)} claims, {done} stage completions")
    verdict = "OK" if summary["log_ok"] else "BROKEN"
    lines.append(f"  audit log: {summary['log_records']} records, hash chain {verdict}")
    lines.append(f"  report: {report_path}")
    return "\n".join(lines)


def markdown_report(summary: dict[str, Any]) -> str:
    out = ["# Pipeline run report", ""]
    out.append(
        f"{summary['agents']} agents processed {summary['items']} sample records through "
        "ingest, summarize, qa and publish. Every number below was counted from this run's "
        "audit log; counts such as conflicts depend on thread timing and vary between runs."
    )
    out += ["", "## Outcome", "", "| Metric | Value |", "| --- | ---: |"]
    out.append(f"| Items done | {summary['done']} |")
    out.append(f"| Items dead-lettered | {summary['dead']} |")
    out.append(f"| Items unfinished | {summary['unfinished']} |")
    out.append(f"| Wall time (s) | {summary['elapsed_seconds']} |")
    out += ["", "## Coordination events", "", "| Event | Count |", "| --- | ---: |"]
    out += [f"| {label} | {_count(summary, key)} |" for key, label in COUNTED]
    out += ["", "## Agents", "", "| Agent | Claims | Stage completions |", "| --- | ---: | ---: |"]
    for agent, counts in summary["per_agent"].items():
        done = counts.get("handoff", 0) + counts.get("complete", 0) + counts.get("rework", 0)
        out.append(f"| {agent} | {counts.get('claim', 0)} | {done} |")
    out += ["", "## Items", "", "| Item | Status | Rework loops | Path through the pipeline |"]
    out.append("| --- | --- | ---: | --- |")
    for row in summary["item_rows"]:
        trail = " → ".join(row["trail"])
        out.append(f"| {row['id']} | {row['status']} | {row['rework']} | {trail} |")
    if summary["dead_letters"]:
        out += ["", "## Dead letters", ""]
        out += [f"- `{d['id']}`: {d['reason']}" for d in summary["dead_letters"]]
    out += ["", "## Published digest", ""]
    for row in summary["item_rows"]:
        if row["status"] == "done":
            terms = ", ".join(row["key_terms"] or [])
            out += [
                f"**{row['title']}** (`{row['id']}`)  ",
                f"{row['summary']}  ",
                f"_{terms}_",
                "",
            ]
    verdict = "verified" if summary["log_ok"] else "BROKEN"
    out += [
        "## Audit log",
        "",
        f"{summary['log_records']} records, hash chain {verdict}. Head hash:",
        "",
        f"`{summary['log_head']}`",
        "",
    ]
    return "\n".join(out)
