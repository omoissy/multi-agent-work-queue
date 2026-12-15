"""Run the pipeline end to end with several agents in threads and summarize the audit log."""

from __future__ import annotations

import json
import random
import shutil
import threading
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent_queue.agent import Agent
from agent_queue.backoff import Backoff
from agent_queue.clock import SystemClock
from agent_queue.faults import FaultPlan, demo_plan
from agent_queue.llm import LLM, MockLLM
from agent_queue.models import DEAD, DONE
from agent_queue.stages import STAGES, TRANSITIONS, build_handlers, uncovered_stages
from agent_queue.store import FileQueueStore

SAMPLE_PATH = Path(__file__).parent / "data" / "sample_papers.jsonl"

# The first agent can do every stage, so a run with a single agent still finishes.
AGENT_STAGES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("agent-1", STAGES),
    ("agent-2", ("ingest", "summarize")),
    ("agent-3", ("summarize", "qa")),
    ("agent-4", ("qa", "publish")),
)


@dataclass
class RunConfig:
    out_dir: Path
    agents: int = 4
    ttl: float = 0.6
    work_delay: float = 0.03
    seed: int = 7
    faults: bool = True
    timeout: float = 60.0
    llm: LLM | None = None
    sample: Path = SAMPLE_PATH
    max_attempts: int = 3


def load_sample(path: Path = SAMPLE_PATH) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def run_pipeline(cfg: RunConfig) -> dict[str, Any]:
    """Run all agents until every item is done or dead-lettered; return the run summary."""
    if not 1 <= cfg.agents <= len(AGENT_STAGES):
        raise ValueError(f"agents must be between 1 and {len(AGENT_STAGES)}")
    missing = uncovered_stages(AGENT_STAGES[: cfg.agents])
    if missing:
        raise ValueError(f"no agent serves stage(s) {', '.join(missing)}; items would never finish")
    if cfg.out_dir.exists():
        shutil.rmtree(cfg.out_dir)
    cfg.out_dir.mkdir(parents=True)

    store = FileQueueStore(
        cfg.out_dir / "queue", max_attempts=cfg.max_attempts, transitions=TRANSITIONS
    )
    handlers = build_handlers(cfg.llm or MockLLM(), cfg.out_dir)
    plan: FaultPlan = demo_plan() if cfg.faults else FaultPlan()
    for record in load_sample(cfg.sample):
        store.enqueue(record["id"], STAGES[0], record)

    stop = threading.Event()
    agents = [
        Agent(
            name,
            store,
            handlers,
            stages,
            ttl=cfg.ttl,
            backoff=Backoff(rng=random.Random(f"{cfg.seed}:{name}")),
            faults=plan,
            work_delay=cfg.work_delay,
        )
        for name, stages in AGENT_STAGES[: cfg.agents]
    ]
    threads = [threading.Thread(target=a.run, args=(stop,), name=a.name) for a in agents]
    clock = SystemClock()
    started = clock.now()
    for thread in threads:
        thread.start()
    deadline = started + cfg.timeout
    while not store.all_terminal() and clock.now() < deadline:
        clock.sleep(0.02)
    stop.set()
    for thread in threads:
        thread.join()  # lets a stalled agent finish its (rejected) completion attempt
    elapsed = clock.now() - started
    return summarize_run(store, [a.name for a in agents], elapsed, cfg)


def summarize_run(
    store: FileQueueStore, agent_names: list[str], elapsed: float, cfg: RunConfig
) -> dict[str, Any]:
    records = store.audit.read()
    events = Counter(r["event"] for r in records)
    items = store.list_items()
    per_agent: dict[str, Counter[str]] = {name: Counter() for name in agent_names}
    for record in records:
        if record["actor"] in per_agent:
            per_agent[record["actor"]][record["event"]] += 1
    verify = store.audit.verify()
    return {
        "items": len(items),
        "done": sum(1 for i in items if i.status == DONE),
        "dead": sum(1 for i in items if i.status == DEAD),
        "unfinished": sum(1 for i in items if not i.terminal),
        "events": dict(events),
        "per_agent": {n: dict(c) for n, c in per_agent.items()},
        "elapsed_seconds": round(elapsed, 2),
        "agents": len(agent_names),
        "ttl": cfg.ttl,
        "faults": cfg.faults,
        "log_records": verify.records,
        "log_ok": verify.ok,
        "log_head": verify.head,
        "dead_letters": [{"id": i.id, "reason": i.last_error} for i in items if i.status == DEAD],
        "item_rows": [
            {
                "id": i.id,
                "status": i.status,
                "title": (i.artifacts.get("ingest") or {}).get("title") or i.payload.get("title"),
                "rework": i.rework_count,
                "trail": [f"{t['stage']}:{t['agent']}:{t['outcome']}" for t in i.trail],
                "summary": (i.artifacts.get("summarize") or {}).get("summary"),
                "key_terms": (i.artifacts.get("summarize") or {}).get("key_terms"),
            }
            for i in items
        ],
    }
