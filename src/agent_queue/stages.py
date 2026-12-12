"""The demo pipeline: ingest -> summarize -> qa -> publish.

Handlers are idempotent: running one twice on the same item (after a lease expiry, say)
produces the same artifact, so at-least-once execution is safe.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent_queue.errors import PermanentError
from agent_queue.llm import LLM
from agent_queue.models import Item

STAGES = ("ingest", "summarize", "qa", "publish")
# Allowed handoffs. QA is the only stage that can send work back, and nothing reaches
# publish without passing QA. None means the item is finished.
TRANSITIONS: dict[str, tuple[str | None, ...]] = {
    "ingest": ("summarize",),
    "summarize": ("qa",),
    "qa": ("publish", "summarize"),
    "publish": (None,),
}
SYSTEM_PROMPT = (
    "You summarize research abstracts. Reply with JSON only: "
    '{"summary": one sentence, "key_terms": three terms taken from the abstract}.'
)
MIN_ABSTRACT_CHARS = 40
SUMMARY_RANGE = (40, 300)


@dataclass(frozen=True)
class StageOutcome:
    result: dict[str, Any]
    next_stage: str | None
    feedback: str | None = None
    rework: bool = False


Handler = Callable[[Item], StageOutcome]


def uncovered_stages(
    agent_stages: Iterable[tuple[str, Iterable[str]]], stages: Iterable[str] = STAGES
) -> list[str]:
    """Stages that no agent serves. An item handed to one would wait forever."""
    served = {stage for _, owned in agent_stages for stage in owned}
    return [stage for stage in stages if stage not in served]


def next_stage(stage: str) -> str | None:
    index = STAGES.index(stage) + 1
    return STAGES[index] if index < len(STAGES) else None


def ingest(item: Item) -> StageOutcome:
    record = item.payload
    abstract = " ".join(str(record.get("abstract") or "").split())
    title = " ".join(str(record.get("title") or "").split())
    if not title or len(abstract) < MIN_ABSTRACT_CHARS:
        raise PermanentError(f"record {item.id} has no usable title/abstract")
    result = {
        "title": title,
        "abstract": abstract,
        "year": record.get("year"),
        "venue": record.get("venue"),
        "word_count": len(abstract.split()),
    }
    return StageOutcome(result, next_stage("ingest"))


def make_summarize(llm: LLM) -> Handler:
    def summarize(item: Item) -> StageOutcome:
        record = item.artifacts["ingest"]
        prompt = f"Record: {item.id}\nAbstract: {record['abstract']}\n"
        if item.feedback:
            prompt += f"REVISION FEEDBACK: {item.feedback}\n"
        raw = llm.complete(SYSTEM_PROMPT, prompt)
        try:
            parsed = json.loads(raw[raw.index("{") : raw.rindex("}") + 1])
            result = {
                "summary": str(parsed["summary"]).strip(),
                "key_terms": [str(t).strip().lower() for t in parsed["key_terms"]],
                "revision": item.rework_count,
            }
        except (ValueError, KeyError, TypeError) as exc:
            raise ValueError(f"model returned unparseable output: {exc}") from exc
        return StageOutcome(result, next_stage("summarize"))

    return summarize


def quality_problems(abstract: str, summary: dict[str, Any]) -> list[str]:
    """Deterministic checks. No model is involved in judging a model's output."""
    problems: list[str] = []
    text = summary.get("summary", "")
    low, high = SUMMARY_RANGE
    if not low <= len(text) <= high:
        problems.append(f"summary length {len(text)} outside {low}-{high}")
    terms = summary.get("key_terms", [])
    if len(terms) < 3:
        problems.append(f"needs 3 key terms, got {len(terms)}")
    lowered = abstract.lower()
    problems.extend(f"key term {t!r} not found in abstract" for t in terms if t not in lowered)
    return problems


def qa(item: Item) -> StageOutcome:
    problems = quality_problems(item.artifacts["ingest"]["abstract"], item.artifacts["summarize"])
    if not problems:
        return StageOutcome({"passed": True, "problems": []}, next_stage("qa"))
    feedback = "; ".join(problems)
    return StageOutcome(
        {"passed": False, "problems": problems}, "summarize", feedback=feedback, rework=True
    )


def render_entry(item: Item) -> str:
    ingest_out = item.artifacts["ingest"]
    summary = item.artifacts["summarize"]
    return (
        f"### {ingest_out['title']}\n"
        f"_{item.id} · {ingest_out['year']} · {ingest_out['venue']}_\n\n"
        f"{summary['summary']}\n\n"
        f"**Key terms:** {', '.join(summary['key_terms'])}\n"
    )


def make_publish(out_dir: Path) -> Handler:
    def publish(item: Item) -> StageOutcome:
        content = render_entry(item)
        target = out_dir / "papers" / f"{item.id}.md"
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=target.parent, suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
        os.replace(tmp, target)  # same bytes every time: re-publishing is harmless
        digest = hashlib.sha256(content.encode()).hexdigest()[:12]
        return StageOutcome({"path": f"papers/{target.name}", "sha256": digest}, None)

    return publish


def build_handlers(llm: LLM, out_dir: Path) -> dict[str, Handler]:
    return {
        "ingest": ingest,
        "summarize": make_summarize(llm),
        "qa": qa,
        "publish": make_publish(out_dir),
    }


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
