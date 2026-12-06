from __future__ import annotations

import pytest

from agent_queue import ConflictError, FakeClock, FileQueueStore
from conftest import events


def test_repeated_complete_with_same_token_does_not_advance_twice(store: FileQueueStore) -> None:
    item = store.enqueue("a-1", "ingest", {})
    claim = store.claim("a-1", "agent-1", item.version, ttl=30)
    first = store.complete("a-1", claim.token, "agent-1", {"n": 1}, "summarize")
    again = store.complete("a-1", claim.token, "agent-1", {"n": 1}, "summarize")

    assert again.version == first.version
    assert again.stage == "summarize"
    assert len(first.trail) == len(again.trail) == 1
    assert len(events(store, "handoff")) == 1
    assert len(events(store, "complete_duplicate")) == 1


def test_duplicate_is_still_recognised_after_the_item_moved_on(store: FileQueueStore) -> None:
    item = store.enqueue("a-1", "ingest", {})
    c1 = store.claim("a-1", "agent-1", item.version, ttl=30)
    store.complete("a-1", c1.token, "agent-1", {}, "summarize")
    current = store.get("a-1")
    assert current is not None
    c2 = store.claim("a-1", "agent-2", current.version, ttl=30)
    # agent-1 retries its old acknowledgement while agent-2 holds the next stage's lease.
    store.complete("a-1", c1.token, "agent-1", {}, "summarize")
    assert store.get("a-1").lease_token == c2.token  # type: ignore[union-attr]


def test_enqueue_is_idempotent(store: FileQueueStore) -> None:
    store.enqueue("a-1", "ingest", {"v": 1})
    again = store.enqueue("a-1", "ingest", {"v": 2})
    assert again.payload == {"v": 1}
    assert len(events(store, "enqueue")) == 1


def test_failed_attempt_backs_off_then_dead_letters(
    store: FileQueueStore, clock: FakeClock
) -> None:
    store.enqueue("a-1", "ingest", {})
    for attempt in range(1, store.max_attempts + 1):
        (candidate,) = store.claimable(["ingest"])
        claim = store.claim("a-1", "agent-1", candidate.version, ttl=30)
        store.fail("a-1", claim.token, "agent-1", "flaky", retry_delay=5)
        item = store.get("a-1")
        assert item is not None
        if attempt < store.max_attempts:
            assert item.status == "pending"
            assert store.claimable(["ingest"]) == []  # still in backoff
            with pytest.raises(ConflictError):
                store.claim("a-1", "agent-2", item.version, ttl=30)
            clock.advance(5)
    assert store.get("a-1").status == "dead"  # type: ignore[union-attr]
    assert len(events(store, "retry_scheduled")) == store.max_attempts - 1


def test_permanent_failure_skips_retries(store: FileQueueStore) -> None:
    item = store.enqueue("a-1", "ingest", {})
    claim = store.claim("a-1", "agent-1", item.version, ttl=30)
    done = store.fail("a-1", claim.token, "agent-1", "bad input", permanent=True)
    assert done.status == "dead" and done.last_error == "bad input"
