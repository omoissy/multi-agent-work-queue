"""End to end: real threads, real files, mock LLM, scripted failures."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from agent_queue.cli import main
from agent_queue.llm import MockLLM, OpenAICompatibleLLM, keywords, llm_from_env
from agent_queue.runner import RunConfig, load_sample, run_pipeline
from agent_queue.stages import quality_problems


@pytest.fixture(scope="module")
def run_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("run") / "out"


@pytest.fixture(scope="module")
def run(run_dir: Path) -> dict[str, Any]:
    return run_pipeline(RunConfig(out_dir=run_dir, ttl=0.4, work_delay=0.01))


def test_every_good_record_is_published_and_the_bad_one_dead_lettered(run: dict[str, Any]) -> None:
    sample = load_sample()
    assert run["items"] == len(sample) == 13
    assert (run["done"], run["dead"], run["unfinished"]) == (12, 1, 0)
    assert [d["id"] for d in run["dead_letters"]] == ["p-013"]


def test_scripted_failures_were_recovered_and_audited(run: dict[str, Any]) -> None:
    ev = run["events"]
    assert ev["agent_crash"] == 1
    assert ev["lease_expired_reclaim"] == 2  # the crashed agent's item and the stalled one
    assert ev["stale_completion_rejected"] == 1
    assert ev["ack_lost"] == 1 and ev["complete_duplicate"] == 1
    assert ev["rework"] == 3  # records the mock model first answers incompletely
    assert run["log_ok"]


def test_no_item_was_completed_twice_per_stage(run: dict[str, Any]) -> None:
    for row in run["item_rows"]:
        if row["status"] == "done":
            outcomes = [
                t.split(":")[0] for t in row["trail"] if t.endswith(("handoff", "complete"))
            ]
            assert outcomes.count("publish") == 1
            assert outcomes.count("ingest") == 1


def test_more_than_one_agent_did_real_work(run: dict[str, Any]) -> None:
    busy = [a for a, c in run["per_agent"].items() if c.get("claim", 0) > 0]
    assert len(busy) >= 3


def test_published_files_exist_once_per_done_item(run: dict[str, Any], run_dir: Path) -> None:
    files = sorted(p.stem for p in (run_dir / "papers").glob("*.md"))
    done = sorted(r["id"] for r in run["item_rows"] if r["status"] == "done")
    assert files == done and len(files) == 12
    assert not list((run_dir / "papers").glob("*.tmp"))


def test_cli_demo_writes_report_and_verifies_log(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("AGENT_QUEUE_LLM", raising=False)
    out = tmp_path / "out"
    code = main(["demo", "--out", str(out), "--ttl", "0.4", "--work-delay", "0.005"])
    assert code == 0
    assert "hash chain OK" in capsys.readouterr().out
    report = (out / "report.md").read_text()
    assert "# Pipeline run report" in report
    assert len(list((out / "papers").glob("*.md"))) == 12
    assert main(["verify-log", str(out / "queue" / "audit.jsonl")]) == 0


def test_single_agent_still_finishes(tmp_path: Path) -> None:
    summary = run_pipeline(
        RunConfig(out_dir=tmp_path / "out", agents=1, ttl=0.3, work_delay=0.0, faults=False)
    )
    assert (summary["done"], summary["dead"]) == (12, 1)
    assert summary["events"].get("claim_conflict", 0) == 0


def test_mock_llm_is_deterministic_and_fixes_itself_on_feedback() -> None:
    llm = MockLLM()
    prompt = "Record: p-008\nAbstract: Hash chains link every log entry. Chains detect edits.\n"
    assert llm.complete("s", prompt) == llm.complete("s", prompt)
    assert '"key_terms": []' in llm.complete("s", prompt)
    assert '"key_terms": []' not in llm.complete("s", prompt + "REVISION FEEDBACK: add terms\n")


def test_keywords_are_stable() -> None:
    text = "Leases leases leases protect shared queues. Queues recover from crashed agents."
    assert keywords(text) == ["leases", "queues", "agents"]


def test_quality_checker_flags_problems() -> None:
    abstract = "Hash chains make edits detectable in long audit logs of agent systems."
    good = {
        "summary": "Hash chains make edits to audit logs detectable.",
        "key_terms": ["chains", "edits", "audit"],
    }
    assert quality_problems(abstract, good) == []
    bad = {"summary": "short", "key_terms": ["chains", "unrelated"]}
    problems = quality_problems(abstract, bad)
    assert len(problems) == 3


def test_llm_selection_from_environment() -> None:
    assert isinstance(llm_from_env({}), MockLLM)
    with pytest.raises(SystemExit):
        llm_from_env({"AGENT_QUEUE_LLM": "openai"})
    with pytest.raises(SystemExit):
        llm_from_env({"AGENT_QUEUE_LLM": "nonsense"})
    real = llm_from_env(
        {
            "AGENT_QUEUE_LLM": "openai",
            "AGENT_QUEUE_LLM_MODEL": "some-model",
            "AGENT_QUEUE_LLM_API_KEY": "k",
            "AGENT_QUEUE_LLM_BASE_URL": "http://localhost:9/v1/",
        }
    )
    assert isinstance(real, OpenAICompatibleLLM) and real.base_url == "http://localhost:9/v1"


def test_openai_adapter_builds_a_chat_request(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    def fake_post(self: OpenAICompatibleLLM, body: dict[str, Any]) -> dict[str, Any]:
        seen.update(body)
        return {"choices": [{"message": {"content": "hello"}}]}

    monkeypatch.setattr(OpenAICompatibleLLM, "_post", fake_post)
    llm = OpenAICompatibleLLM("m", "k")
    assert llm.complete("sys", "user") == "hello"
    assert seen["model"] == "m" and seen["messages"][1] == {"role": "user", "content": "user"}
