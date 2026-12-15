"""The run check passes on a real run and fails on each kind of broken output."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from agent_queue.check import check_run, illegal_step
from agent_queue.runner import RunConfig, run_pipeline


@pytest.fixture(scope="module")
def good_run(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("check") / "out"
    run_pipeline(RunConfig(out_dir=out, ttl=0.4, work_delay=0.01))
    return out


@pytest.fixture
def run_copy(good_run: Path, tmp_path: Path) -> Path:
    return Path(shutil.copytree(good_run, tmp_path / "out"))


def failed(out: Path) -> list[str]:
    return [c.name for c in check_run(out) if not c.ok]


def test_a_real_run_passes_every_check(good_run: Path) -> None:
    assert failed(good_run) == []


def test_skipping_qa_is_caught(run_copy: Path) -> None:
    path = run_copy / "queue" / "items" / "p-001.json"
    item = json.loads(path.read_text())
    item["trail"] = [t for t in item["trail"] if t["stage"] != "qa"]
    path.write_text(json.dumps(item))
    assert failed(run_copy) == ["legal handoffs"]


def test_an_edited_paper_is_caught(run_copy: Path) -> None:
    page = run_copy / "papers" / "p-002.md"
    page.write_text(page.read_text() + "edited\n")
    assert failed(run_copy) == ["published output"]


def test_an_edited_audit_record_is_caught(run_copy: Path) -> None:
    log = run_copy / "queue" / "audit.jsonl"
    lines = log.read_text().splitlines()
    record = json.loads(lines[3])
    record["data"]["stage"] = "qa"
    lines[3] = json.dumps(record, sort_keys=True, separators=(",", ":"))
    log.write_text("\n".join(lines) + "\n")
    assert "audit log" in failed(run_copy)


def test_an_unfinished_item_is_caught(run_copy: Path) -> None:
    path = run_copy / "queue" / "items" / "p-004.json"
    item = json.loads(path.read_text())
    item["status"] = "pending"
    path.write_text(json.dumps(item))
    assert "all finished" in failed(run_copy)


def test_illegal_step_names_the_bad_handoff() -> None:
    trail = [
        {"stage": "ingest", "outcome": "handoff"},
        {"stage": "summarize", "outcome": "handoff"},
        {"stage": "publish", "outcome": "complete"},
    ]
    assert illegal_step(trail) == "summarize -> publish"
