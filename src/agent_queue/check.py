"""Check a finished demo run against the guarantees the queue makes.

``agent-queue check out`` reads what a run left on disk (item files, the audit log and the
published papers) and reports each guarantee as PASS or FAIL. Unit tests show the parts
work; this shows that a whole run, with real threads and the scripted faults, still did.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent_queue.audit import verify_file
from agent_queue.faults import CRASH, LOSE_ACK, STALL, demo_plan
from agent_queue.models import DONE, Item
from agent_queue.stages import STAGES, TRANSITIONS

ADVANCING = ("handoff", "rework", "complete")


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


def _load_items(queue_dir: Path) -> list[Item]:
    return [
        Item.from_dict(json.loads(p.read_text(encoding="utf-8")))
        for p in sorted((queue_dir / "items").glob("*.json"))
    ]


def illegal_step(
    trail: Sequence[Mapping[str, Any]],
    transitions: Mapping[str, Sequence[str | None]] = TRANSITIONS,
) -> str | None:
    """The first step of a done item's trail that the transition map does not allow."""
    stages = [str(t["stage"]) for t in trail if t["outcome"] in ADVANCING]
    if not stages or stages[0] != STAGES[0]:
        return f"starts at {stages[0] if stages else 'nothing'}, not {STAGES[0]}"
    for here, there in zip(stages, stages[1:], strict=False):
        if there not in transitions.get(here, ()):
            return f"{here} -> {there}"
    if trail[-1]["outcome"] != "complete" or None not in transitions.get(stages[-1], ()):
        return f"ends at {stages[-1]}:{trail[-1]['outcome']}"
    return None


def _fault_traces(records: list[dict[str, Any]]) -> list[str]:
    def seen(event: str, item_id: str) -> bool:
        return any(r["event"] == event and r["item_id"] == item_id for r in records)

    missing = []
    for (item_id, stage), kind in sorted(demo_plan().faults.items()):
        if kind == CRASH:
            needed = ["agent_crash", "lease_expired_reclaim"]
        elif kind == LOSE_ACK:
            needed = ["ack_lost", "complete_duplicate"]
        elif kind == STALL and seen("lease_expired_reclaim", item_id):
            needed = ["stale_completion_rejected"]  # someone took over: the late write must fail
        else:
            needed = []
        missing += [f"{item_id}/{stage} {kind}: no {e}" for e in needed if not seen(e, item_id)]
    return missing


def check_run(out_dir: Path, *, faults: bool = True) -> list[Check]:
    queue_dir = out_dir / "queue"
    items = _load_items(queue_dir)
    log = verify_file(queue_dir / "audit.jsonl")
    checks = [
        Check(
            "audit log",
            log.ok and log.records > 0,
            f"{log.records} records, chain {'intact' if log.ok else f'broken: {log.error}'}",
        )
    ]

    open_items = [i.id for i in items if not i.terminal]
    finished = bool(items) and not open_items
    checks.append(Check("all finished", finished, f"{len(items)} items, open: {open_items}"))

    done = [i for i in items if i.status == DONE]
    bad_paths = {i.id: illegal_step(i.trail) for i in done}
    bad_paths = {k: v for k, v in bad_paths.items() if v}
    checks.append(
        Check("legal handoffs", not bad_paths, f"{len(done)} done items checked, bad: {bad_paths}")
    )

    papers = out_dir / "papers"
    wrong = []
    for item in done:
        page = papers / f"{item.id}.md"
        expected = item.artifacts.get("publish", {}).get("sha256")
        actual = hashlib.sha256(page.read_bytes()).hexdigest()[:12] if page.exists() else None
        if actual != expected:
            wrong.append(item.id)
    extra = sorted({p.stem for p in papers.glob("*.md")} - {i.id for i in done})
    leftovers = [p.name for p in papers.glob("*.tmp")]
    checks.append(
        Check(
            "published output",
            not (wrong or extra or leftovers),
            f"{len(done) - len(wrong)}/{len(done)} pages match their hash, "
            f"extra: {extra}, temp files: {leftovers}",
        )
    )

    dead_without_reason = [i.id for i in items if i.status == "dead" and not i.last_error]
    checks.append(
        Check(
            "dead letters explained",
            not dead_without_reason,
            f"{sum(1 for i in items if i.status == 'dead')} dead, no reason: {dead_without_reason}",
        )
    )

    if faults:
        records = [json.loads(line) for line in (queue_dir / "audit.jsonl").open(encoding="utf-8")]
        missing = _fault_traces(records)
        checks.append(
            Check(
                "scripted faults recovered",
                not missing,
                f"{len(demo_plan().faults)} faults, missing evidence: {missing}",
            )
        )
    return checks


def format_checks(checks: Sequence[Check]) -> str:
    lines = [f"{'PASS' if c.ok else 'FAIL'}  {c.name}: {c.detail}" for c in checks]
    passed = sum(c.ok for c in checks)
    lines.append(f"{passed}/{len(checks)} checks passed")
    return "\n".join(lines)
