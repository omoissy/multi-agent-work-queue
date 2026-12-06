from __future__ import annotations

import pytest

from agent_queue import ConflictError, FakeClock, FileQueueStore, LeaseLostError
from conftest import events


def test_live_lease_blocks_other_agents(store: FileQueueStore) -> None:
    item = store.enqueue("a-1", "ingest", {})
    store.claim("a-1", "agent-1", item.version, ttl=10)
    current = store.get("a-1")
    assert current is not None
    assert store.claimable(["ingest"]) == []
    with pytest.raises(ConflictError) as err:
        store.claim("a-1", "agent-2", current.version, ttl=10)
    assert err.value.reason == "not_claimable"


def test_expired_lease_is_reclaimed_and_old_holder_is_fenced_off(
    store: FileQueueStore, clock: FakeClock
) -> None:
    item = store.enqueue("a-1", "ingest", {})
    first = store.claim("a-1", "agent-1", item.version, ttl=10)

    clock.advance(10.5)
    (reclaimable,) = store.claimable(["ingest"])
    second = store.claim("a-1", "agent-2", reclaimable.version, ttl=10)
    assert second.token != first.token

    # The first agent wakes up late and tries to finish: rejected.
    with pytest.raises(LeaseLostError):
        store.complete("a-1", first.token, "agent-1", {"late": True}, "summarize")
    assert store.get("a-1").stage == "ingest"  # type: ignore[union-attr]

    done = store.complete("a-1", second.token, "agent-2", {"ok": True}, "summarize")
    assert done.stage == "summarize"
    assert done.artifacts["ingest"] == {"ok": True}

    (reclaim,) = events(store, "lease_expired_reclaim")
    assert reclaim["data"]["previous_holder"] == "agent-1"
    assert len(events(store, "stale_completion_rejected")) == 1


def test_renew_extends_the_lease(store: FileQueueStore, clock: FakeClock) -> None:
    item = store.enqueue("a-1", "ingest", {})
    claim = store.claim("a-1", "agent-1", item.version, ttl=10)
    clock.advance(8)
    store.renew("a-1", claim.token, "agent-1", ttl=10)
    clock.advance(8)  # 16s after the claim, but only 8s after the renewal
    assert store.claimable(["ingest"]) == []
    clock.advance(3)
    assert [i.id for i in store.claimable(["ingest"])] == ["a-1"]


def test_item_is_dead_lettered_after_repeated_lease_expiry(
    store: FileQueueStore, clock: FakeClock
) -> None:
    store.enqueue("a-1", "ingest", {})
    for n in range(store.max_attempts):
        (candidate,) = store.claimable(["ingest"])
        store.claim("a-1", f"agent-{n}", candidate.version, ttl=1)
        clock.advance(2)  # each holder vanishes without finishing
    (candidate,) = store.claimable(["ingest"])
    with pytest.raises(ConflictError) as err:
        store.claim("a-1", "agent-x", candidate.version, ttl=1)
    assert err.value.reason == "dead_lettered"
    assert store.get("a-1").status == "dead"  # type: ignore[union-attr]
