"""Many agents try to claim the same item at the same version: exactly one wins."""

from __future__ import annotations

import multiprocessing
import sys
import threading
from pathlib import Path

import pytest

from agent_queue import ConflictError, FileQueueStore
from agent_queue.stages import TRANSITIONS
from conftest import events


def test_only_one_of_many_threads_wins(store: FileQueueStore) -> None:
    item = store.enqueue("a-1", "ingest", {})
    contenders = 8
    barrier = threading.Barrier(contenders)
    winners: list[str] = []
    losers: list[str] = []

    def attempt(name: str) -> None:
        barrier.wait()
        try:
            store.claim("a-1", name, item.version, ttl=30)
            winners.append(name)
        except ConflictError as exc:
            losers.append(exc.reason)

    threads = [threading.Thread(target=attempt, args=(f"agent-{n}",)) for n in range(contenders)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(winners) == 1
    assert len(losers) == contenders - 1
    assert len(events(store, "claim")) == 1
    assert len(events(store, "claim_conflict")) == contenders - 1
    assert store.audit.verify().ok


def test_stale_version_is_rejected_even_if_item_looks_free(store: FileQueueStore) -> None:
    item = store.enqueue("a-1", "ingest", {})
    claim = store.claim("a-1", "agent-1", item.version, ttl=30)
    store.fail("a-1", claim.token, "agent-1", "boom", retry_delay=0)
    with pytest.raises(ConflictError) as err:
        store.claim("a-1", "agent-2", item.version, ttl=30)  # version read before the fail
    assert err.value.reason == "stale_version"


def _claim_in_process(args: tuple[str, str, int]) -> str:
    root, name, version = args
    store = FileQueueStore(Path(root), transitions=TRANSITIONS)
    try:
        store.claim("a-1", name, version, ttl=30)
        return "won"
    except ConflictError:
        return "lost"


@pytest.mark.skipif(sys.platform != "linux", reason="uses fork")
def test_only_one_of_many_processes_wins(tmp_path: Path) -> None:
    store = FileQueueStore(tmp_path / "queue", transitions=TRANSITIONS)
    item = store.enqueue("a-1", "ingest", {})
    ctx = multiprocessing.get_context("fork")
    with ctx.Pool(6) as pool:
        results = pool.map(
            _claim_in_process, [(str(store.root), f"agent-{n}", item.version) for n in range(6)]
        )
    assert results.count("won") == 1
    assert results.count("lost") == 5
    assert store.audit.verify().ok
