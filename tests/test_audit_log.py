from __future__ import annotations

from pathlib import Path

from agent_queue import AuditLog, FileQueueStore
from agent_queue.audit import GENESIS, verify_file


def _populated(store: FileQueueStore) -> Path:
    for n in range(4):
        item = store.enqueue(f"a-{n}", "ingest", {})
        claim = store.claim(item.id, "agent-1", item.version, ttl=30)
        store.complete(item.id, claim.token, "agent-1", {}, "summarize")
    return store.audit.path


def test_fresh_log_verifies_and_chains_from_genesis(store: FileQueueStore) -> None:
    path = _populated(store)
    result = verify_file(path)
    assert result.ok and result.records == 12
    records = store.audit.read()
    assert records[0]["prev"] == GENESIS
    assert all(b["prev"] == a["hash"] for a, b in zip(records, records[1:], strict=False))
    assert [r["seq"] for r in records] == list(range(12))


def test_editing_a_record_is_detected(store: FileQueueStore) -> None:
    path = _populated(store)
    lines = path.read_text().splitlines()
    lines[5] = lines[5].replace("agent-1", "agent-9")
    path.write_text("\n".join(lines) + "\n")
    result = verify_file(path)
    assert not result.ok and result.bad_index == 5


def test_deleting_a_record_is_detected(store: FileQueueStore) -> None:
    path = _populated(store)
    lines = path.read_text().splitlines()
    del lines[3]
    path.write_text("\n".join(lines) + "\n")
    result = verify_file(path)
    assert not result.ok and result.bad_index == 3


def test_reordering_records_is_detected(store: FileQueueStore) -> None:
    path = _populated(store)
    lines = path.read_text().splitlines()
    lines[2], lines[3] = lines[3], lines[2]
    path.write_text("\n".join(lines) + "\n")
    assert not verify_file(path).ok


def test_tail_truncation_is_only_detectable_against_a_known_head(store: FileQueueStore) -> None:
    path = _populated(store)
    head = verify_file(path).head
    lines = path.read_text().splitlines()
    path.write_text("\n".join(lines[:-2]) + "\n")
    shortened = verify_file(path)
    assert shortened.ok  # the chain alone cannot tell...
    assert shortened.head != head  # ...but a recorded head hash can


def test_appends_continue_the_chain_across_instances(tmp_path: Path) -> None:
    path = tmp_path / "audit.jsonl"
    AuditLog(path).append(1.0, "a", "one", None, {})
    AuditLog(path).append(2.0, "b", "two", "x", {"k": 1})
    assert verify_file(path).ok and verify_file(path).records == 2


def test_long_records_are_chained_correctly(tmp_path: Path) -> None:
    log = AuditLog(tmp_path / "audit.jsonl")
    log.append(1.0, "a", "big", None, {"blob": "x" * 20_000})
    log.append(2.0, "a", "next", None, {})
    assert log.verify().ok


def test_garbage_line_is_reported(store: FileQueueStore) -> None:
    path = _populated(store)
    with path.open("a") as fh:
        fh.write("not json\n")
    result = verify_file(path)
    assert not result.ok and result.bad_index == 12


def test_a_torn_final_record_is_dropped_and_logged(tmp_path: Path) -> None:
    """A crash mid-write leaves a partial last line; the next append recovers and says so."""
    log = AuditLog(tmp_path / "audit.jsonl")
    log.append(1.0, "a", "one", None, {})
    partial = '{"seq":1,"actor":"a","ev'
    with log.path.open("a", encoding="utf-8") as fh:
        fh.write(partial)
    log.append(2.0, "a", "two", None, {})
    assert log.verify().ok
    events = [(r["event"], r["data"]) for r in log.read()]
    assert events == [("one", {}), ("torn_tail_dropped", {"bytes": len(partial)}), ("two", {})]
