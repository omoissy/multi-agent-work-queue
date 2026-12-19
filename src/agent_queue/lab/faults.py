"""Six deterministic, seeded multi-agent coordination fault scenarios."""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass

from agent_queue.clock import FakeClock
from agent_queue.lab.adapters import QueueAdapter
from agent_queue.lab.replay import TraceRecorder

ScenarioFn = Callable[[QueueAdapter, FakeClock, random.Random, TraceRecorder], None]


@dataclass(frozen=True)
class FaultScenario:
    id: str
    title: str
    category: str
    summary: str
    failure_mechanism: str
    run: ScenarioFn


def _enqueue_batch(
    adapter: QueueAdapter,
    recorder: TraceRecorder,
    rng: random.Random,
    *,
    prefix: str,
    count: int,
    max_retries: int = 3,
) -> list[str]:
    task_ids: list[str] = []
    for i in range(1, count + 1):
        tid = f"{prefix}-{i:02d}"
        payload = {"job": prefix, "shard": i, "nonce": rng.randint(1000, 9999)}
        rec = adapter.enqueue(tid, payload, idempotency_key=f"idem:{tid}", max_retries=max_retries)
        recorder.register_task(tid)
        recorder.record(
            kind="enqueue",
            task_id=tid,
            worker_id=None,
            fencing_token=0,
            outcome="enqueued",
            message=f"Enqueued {tid} (idempotency_key={rec.idempotency_key})",
            detail={"max_retries": max_retries, "shard": i},
        )
        task_ids.append(tid)
    return task_ids


def _drain_remaining(
    adapter: QueueAdapter,
    clock: FakeClock,
    recorder: TraceRecorder,
    workers: list[str],
    lease_ttl: float,
    *,
    max_steps: int = 12,
) -> None:
    for idx in range(max_steps):
        worker = workers[idx % len(workers)]
        claim = adapter.claim(worker, lease_ttl)
        if claim is None:
            return
        recorder.record(
            kind="claim",
            task_id=claim.task_id,
            worker_id=worker,
            fencing_token=claim.fencing_token,
            outcome="claimed",
            message=f"{worker} claimed {claim.task_id} with token #{claim.fencing_token}",
            detail={"attempt": claim.attempt},
        )
        clock.advance(0.25)
        res = adapter.complete(
            claim.task_id,
            worker,
            claim.fencing_token,
            {"status": "ok", "worker": worker, "token": claim.fencing_token},
            idempotency_key=claim.idempotency_key,
        )
        recorder.record(
            kind="complete",
            task_id=claim.task_id,
            worker_id=worker,
            fencing_token=claim.fencing_token,
            outcome=res.outcome,
            message=f"{worker} completed {claim.task_id} ({res.outcome})",
            detail={"reason": res.reason},
        )


def _scenario_lease_expiry_zombie(
    adapter: QueueAdapter,
    clock: FakeClock,
    rng: random.Random,
    recorder: TraceRecorder,
) -> None:
    lease_ttl = round(rng.uniform(4.0, 8.0), 2)
    extra_tasks = rng.randint(1, 2)
    workers = [f"worker-{w}" for w in rng.sample(["alpha", "beta", "gamma"], 3)]
    _enqueue_batch(adapter, recorder, rng, prefix="zombie", count=1)

    w1, w2 = workers[0], workers[1]
    c1 = adapter.claim(w1, lease_ttl)
    assert c1 is not None
    recorder.record(
        kind="claim",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome="claimed",
        message=f"{w1} claimed {c1.task_id} (token #{c1.fencing_token}, ttl={lease_ttl}s)",
        detail={"lease_ttl": lease_ttl},
    )

    stall_sec = round(lease_ttl + rng.uniform(1.0, 3.0), 2)
    clock.advance(stall_sec)
    recorder.record(
        kind="fault",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome="fault_injected",
        message=f"FAULT: {w1} paused {stall_sec}s (exceeded {lease_ttl}s lease TTL)",
        detail={"fault": "gc_pause_past_ttl", "stall_sec": stall_sec},
    )

    c2 = adapter.claim(w2, lease_ttl)
    assert c2 is not None and c2.task_id == c1.task_id
    recorder.record(
        kind="reclaim",
        task_id=c2.task_id,
        worker_id=w2,
        fencing_token=c2.fencing_token,
        outcome="reclaimed",
        message=f"{w2} reclaimed expired lease on {c2.task_id} (token #{c2.fencing_token})",
        detail={"previous_worker": w1, "previous_token": c1.fencing_token},
    )

    clock.advance(0.5)
    r2 = adapter.complete(
        c2.task_id,
        w2,
        c2.fencing_token,
        {"status": "ok", "worker": w2, "token": c2.fencing_token},
        idempotency_key=c2.idempotency_key,
    )
    recorder.record(
        kind="complete",
        task_id=c2.task_id,
        worker_id=w2,
        fencing_token=c2.fencing_token,
        outcome=r2.outcome,
        message=f"{w2} committed {c2.task_id} with fresh token #{c2.fencing_token} ({r2.outcome})",
        detail={"reason": r2.reason},
    )

    clock.advance(0.3)
    r1 = adapter.complete(
        c1.task_id,
        w1,
        c1.fencing_token,
        {"status": "stale_zombie_write", "worker": w1, "token": c1.fencing_token},
        idempotency_key=c1.idempotency_key,
    )
    recorder.record(
        kind="complete",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome=r1.outcome,
        message=f"Zombie {w1} attempted stale write with token #{c1.fencing_token} -> {r1.outcome}",
        detail={"reason": r1.reason, "current_token": r1.current_token},
    )

    _enqueue_batch(adapter, recorder, rng, prefix="zombie-bg", count=extra_tasks)
    _drain_remaining(adapter, clock, recorder, workers, lease_ttl)


def _scenario_lost_ack_duplicate_delivery(
    adapter: QueueAdapter,
    clock: FakeClock,
    rng: random.Random,
    recorder: TraceRecorder,
) -> None:
    lease_ttl = round(rng.uniform(5.0, 9.0), 2)
    extra_tasks = rng.randint(1, 2)
    retries = rng.randint(1, 2)
    workers = [f"worker-{w}" for w in rng.sample(["alpha", "beta", "gamma"], 3)]
    _enqueue_batch(adapter, recorder, rng, prefix="ackdrop", count=1 + extra_tasks)

    w1 = workers[0]
    c1 = adapter.claim(w1, lease_ttl)
    assert c1 is not None
    recorder.record(
        kind="claim",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome="claimed",
        message=f"{w1} claimed {c1.task_id} (token #{c1.fencing_token})",
        detail={"idempotency_key": c1.idempotency_key},
    )

    clock.advance(0.6)
    first = adapter.complete(
        c1.task_id,
        w1,
        c1.fencing_token,
        {"status": "ok", "worker": w1, "delivery": 1},
        idempotency_key=c1.idempotency_key,
    )
    recorder.record(
        kind="complete",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome=first.outcome,
        message=f"{w1} committed {c1.task_id} ({first.outcome})",
        detail={"reason": first.reason},
    )

    recorder.record(
        kind="fault",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome="fault_injected",
        message=f"FAULT: completion ACK dropped on wire; {w1} retries {retries}x",
        detail={"fault": "lost_ack", "duplicate_retries": retries},
    )

    for retry_idx in range(1, retries + 1):
        clock.advance(0.4)
        dup = adapter.complete(
            c1.task_id,
            w1,
            c1.fencing_token,
            {"status": "ok", "worker": w1, "delivery": retry_idx + 1},
            idempotency_key=c1.idempotency_key,
        )
        recorder.record(
            kind="complete",
            task_id=c1.task_id,
            worker_id=w1,
            fencing_token=c1.fencing_token,
            outcome=dup.outcome,
            message=(
                f"Duplicate delivery #{retry_idx} from {w1} "
                f"(key={c1.idempotency_key}) -> {dup.outcome}"
            ),
            detail={"reason": dup.reason, "retry_index": retry_idx},
        )

    _drain_remaining(adapter, clock, recorder, workers, lease_ttl)


def _scenario_worker_crash_mid_step(
    adapter: QueueAdapter,
    clock: FakeClock,
    rng: random.Random,
    recorder: TraceRecorder,
) -> None:
    lease_ttl = round(rng.uniform(4.0, 7.0), 2)
    extra_tasks = rng.randint(1, 2)
    workers = [f"worker-{w}" for w in rng.sample(["alpha", "beta", "gamma"], 3)]
    _enqueue_batch(adapter, recorder, rng, prefix="crash", count=1)

    w1, w2 = workers[0], workers[1]
    c1 = adapter.claim(w1, lease_ttl)
    assert c1 is not None
    recorder.record(
        kind="claim",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome="claimed",
        message=f"{w1} claimed {c1.task_id} (token #{c1.fencing_token})",
        detail={"lease_ttl": lease_ttl},
    )

    clock.advance(0.5)
    recorder.record(
        kind="fault",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome="fault_injected",
        message=f"FAULT: {w1} crashed mid-step after partial side effect; lease orphaned",
        detail={"fault": "sigkill_mid_step", "partial_buffer_in_flight": True},
    )

    clock.advance(lease_ttl + 0.5)
    c2 = adapter.claim(w2, lease_ttl)
    assert c2 is not None and c2.task_id == c1.task_id
    recorder.record(
        kind="reclaim",
        task_id=c2.task_id,
        worker_id=w2,
        fencing_token=c2.fencing_token,
        outcome="reclaimed",
        message=f"{w2} reclaimed orphaned task {c2.task_id} (token #{c2.fencing_token})",
        detail={"crashed_worker": w1, "crashed_token": c1.fencing_token},
    )

    clock.advance(0.6)
    r2 = adapter.complete(
        c2.task_id,
        w2,
        c2.fencing_token,
        {"status": "recovered_ok", "worker": w2, "token": c2.fencing_token},
        idempotency_key=c2.idempotency_key,
    )
    recorder.record(
        kind="complete",
        task_id=c2.task_id,
        worker_id=w2,
        fencing_token=c2.fencing_token,
        outcome=r2.outcome,
        message=f"{w2} finished recovered task {c2.task_id} ({r2.outcome})",
        detail={"reason": r2.reason},
    )

    # Simulate delayed flush from crashed worker's buffered proxy request arriving late.
    clock.advance(0.2)
    late = adapter.complete(
        c1.task_id,
        w1,
        c1.fencing_token,
        {"status": "partial_crash_flush", "worker": w1, "token": c1.fencing_token},
        idempotency_key=c1.idempotency_key,
    )
    recorder.record(
        kind="complete",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome=late.outcome,
        message=(
            f"Delayed partial flush from crashed {w1} (token #{c1.fencing_token}) -> {late.outcome}"
        ),
        detail={"reason": late.reason},
    )

    _enqueue_batch(adapter, recorder, rng, prefix="crash-bg", count=extra_tasks)
    _drain_remaining(adapter, clock, recorder, workers, lease_ttl)


def _scenario_stale_fencing_token_race(
    adapter: QueueAdapter,
    clock: FakeClock,
    rng: random.Random,
    recorder: TraceRecorder,
) -> None:
    lease_ttl = round(rng.uniform(3.0, 6.0), 2)
    workers = [f"worker-{w}" for w in rng.sample(["alpha", "beta", "gamma"], 3)]
    _enqueue_batch(adapter, recorder, rng, prefix="race", count=1, max_retries=4)

    w1, w2, w3 = workers[0], workers[1], workers[2]
    c1 = adapter.claim(w1, lease_ttl)
    assert c1 is not None
    recorder.record(
        kind="claim",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome="claimed",
        message=f"{w1} claimed {c1.task_id} (token #{c1.fencing_token})",
        detail={},
    )

    clock.advance(lease_ttl + 0.5)
    c2 = adapter.claim(w2, lease_ttl)
    assert c2 is not None and c2.task_id == c1.task_id
    recorder.record(
        kind="reclaim",
        task_id=c2.task_id,
        worker_id=w2,
        fencing_token=c2.fencing_token,
        outcome="reclaimed",
        message=f"{w2} reclaimed {c2.task_id} (token #{c2.fencing_token})",
        detail={},
    )

    clock.advance(lease_ttl + 0.5)
    c3 = adapter.claim(w3, lease_ttl)
    assert c3 is not None and c3.task_id == c1.task_id
    recorder.record(
        kind="reclaim",
        task_id=c3.task_id,
        worker_id=w3,
        fencing_token=c3.fencing_token,
        outcome="reclaimed",
        message=f"{w3} reclaimed {c3.task_id} (token #{c3.fencing_token})",
        detail={},
    )

    recorder.record(
        kind="fault",
        task_id=c1.task_id,
        worker_id=None,
        fencing_token=c3.fencing_token,
        outcome="fault_injected",
        message=(
            f"FAULT: out-of-order concurrent writes arrive for {c1.task_id} "
            f"(tokens #{c1.fencing_token}, #{c2.fencing_token}, #{c3.fencing_token})"
        ),
        detail={"fault": "out_of_order_fencing_race"},
    )

    # Randomize arrival order of the stale writes relative to the valid write.
    stale_pair = [c1, c2]
    rng.shuffle(stale_pair)
    order = (
        [c3, stale_pair[0], stale_pair[1]]
        if rng.random() < 0.5
        else [stale_pair[0], c3, stale_pair[1]]
    )

    for claim in order:
        clock.advance(0.1)
        res = adapter.complete(
            claim.task_id,
            claim.worker_id,
            claim.fencing_token,
            {"status": "race_write", "worker": claim.worker_id, "token": claim.fencing_token},
            idempotency_key=claim.idempotency_key,
        )
        recorder.record(
            kind="complete",
            task_id=claim.task_id,
            worker_id=claim.worker_id,
            fencing_token=claim.fencing_token,
            outcome=res.outcome,
            message=(
                f"Race write by {claim.worker_id} with token #{claim.fencing_token} "
                f"(current=#{c3.fencing_token}) -> {res.outcome}"
            ),
            detail={"reason": res.reason, "latest_token": c3.fencing_token},
        )

    _enqueue_batch(adapter, recorder, rng, prefix="race-bg", count=1, max_retries=4)
    _drain_remaining(adapter, clock, recorder, workers, lease_ttl)


def _scenario_poison_pill_retry_storm(
    adapter: QueueAdapter,
    clock: FakeClock,
    rng: random.Random,
    recorder: TraceRecorder,
) -> None:
    lease_ttl = round(rng.uniform(4.0, 7.0), 2)
    max_retries = rng.randint(2, 4)
    healthy_count = rng.randint(2, 3)
    workers = [f"worker-{w}" for w in rng.sample(["alpha", "beta", "gamma"], 3)]

    poison_id = "poison-01"
    adapter.enqueue(
        poison_id,
        {"job": "poison", "malformed": True, "nonce": rng.randint(1000, 9999)},
        idempotency_key=f"idem:{poison_id}",
        max_retries=max_retries,
    )
    recorder.register_task(poison_id)
    recorder.record(
        kind="enqueue",
        task_id=poison_id,
        worker_id=None,
        fencing_token=0,
        outcome="enqueued",
        message=f"Enqueued poison-pill {poison_id} (max_retries={max_retries})",
        detail={"poison": True, "max_retries": max_retries},
    )
    _enqueue_batch(
        adapter, recorder, rng, prefix="healthy", count=healthy_count, max_retries=max_retries
    )

    recorder.record(
        kind="fault",
        task_id=poison_id,
        worker_id=None,
        fencing_token=0,
        outcome="fault_injected",
        message=f"FAULT: {poison_id} triggers deterministic crash on every attempt",
        detail={"fault": "poison_pill_retry_storm", "max_retries": max_retries},
    )

    budget = max_retries + healthy_count + 4
    for step_idx in range(budget):
        worker = workers[step_idx % len(workers)]
        claim = adapter.claim(worker, lease_ttl)
        if claim is None:
            break
        recorder.record(
            kind="claim",
            task_id=claim.task_id,
            worker_id=worker,
            fencing_token=claim.fencing_token,
            outcome="claimed",
            message=(
                f"{worker} claimed {claim.task_id} "
                f"(attempt {claim.attempt}, token #{claim.fencing_token})"
            ),
            detail={"attempt": claim.attempt},
        )
        clock.advance(0.3)
        if claim.task_id == poison_id:
            fail_outcome = adapter.fail(
                claim.task_id,
                worker,
                claim.fencing_token,
                "ValueError: corrupt payload schema",
            )
            recorder.record(
                kind="fail",
                task_id=claim.task_id,
                worker_id=worker,
                fencing_token=claim.fencing_token,
                outcome=fail_outcome,
                message=(
                    f"{worker} failed {claim.task_id} (attempt {claim.attempt}) -> {fail_outcome}"
                ),
                detail={"attempt": claim.attempt, "max_retries": max_retries},
            )
        else:
            res = adapter.complete(
                claim.task_id,
                worker,
                claim.fencing_token,
                {"status": "ok", "worker": worker},
                idempotency_key=claim.idempotency_key,
            )
            recorder.record(
                kind="complete",
                task_id=claim.task_id,
                worker_id=worker,
                fencing_token=claim.fencing_token,
                outcome=res.outcome,
                message=f"{worker} completed healthy task {claim.task_id} ({res.outcome})",
                detail={"reason": res.reason},
            )


def _scenario_network_partition_split_brain(
    adapter: QueueAdapter,
    clock: FakeClock,
    rng: random.Random,
    recorder: TraceRecorder,
) -> None:
    lease_ttl = round(rng.uniform(4.0, 8.0), 2)
    extra_tasks = rng.randint(1, 2)
    workers = [f"worker-{w}" for w in rng.sample(["alpha", "beta", "gamma"], 3)]
    _enqueue_batch(adapter, recorder, rng, prefix="split", count=1)

    w1, w2 = workers[0], workers[1]
    c1 = adapter.claim(w1, lease_ttl)
    assert c1 is not None
    recorder.record(
        kind="claim",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome="claimed",
        message=f"{w1} (zone-A) claimed {c1.task_id} (token #{c1.fencing_token})",
        detail={"zone": "zone-A"},
    )

    clock.advance(lease_ttl + round(rng.uniform(0.5, 2.0), 2))
    recorder.record(
        kind="fault",
        task_id=c1.task_id,
        worker_id=w1,
        fencing_token=c1.fencing_token,
        outcome="fault_injected",
        message=f"FAULT: network partition isolates {w1} (zone-A); lease expires on coordinator",
        detail={"fault": "network_partition_split_brain", "isolated_worker": w1},
    )

    c2 = adapter.claim(w2, lease_ttl)
    assert c2 is not None and c2.task_id == c1.task_id
    recorder.record(
        kind="reclaim",
        task_id=c2.task_id,
        worker_id=w2,
        fencing_token=c2.fencing_token,
        outcome="reclaimed",
        message=f"{w2} (zone-B) acquired new lease on {c2.task_id} (token #{c2.fencing_token})",
        detail={"zone": "zone-B", "split_brain_active": True},
    )

    # Partition heals: both workers submit competing completions.
    competing = [c1, c2] if rng.random() < 0.5 else [c2, c1]
    for claim in competing:
        clock.advance(0.25)
        res = adapter.complete(
            claim.task_id,
            claim.worker_id,
            claim.fencing_token,
            {
                "status": "split_brain_commit",
                "worker": claim.worker_id,
                "token": claim.fencing_token,
            },
            idempotency_key=claim.idempotency_key,
        )
        recorder.record(
            kind="complete",
            task_id=claim.task_id,
            worker_id=claim.worker_id,
            fencing_token=claim.fencing_token,
            outcome=res.outcome,
            message=(
                f"Partition-healed write from {claim.worker_id} "
                f"(token #{claim.fencing_token}) -> {res.outcome}"
            ),
            detail={"reason": res.reason, "current_token": res.current_token},
        )

    _enqueue_batch(adapter, recorder, rng, prefix="split-bg", count=extra_tasks)
    _drain_remaining(adapter, clock, recorder, workers, lease_ttl)


SCENARIO_LIST: tuple[FaultScenario, ...] = (
    FaultScenario(
        id="lease_expiry_zombie",
        title="Lease Expiry Zombie",
        category="Stale Owner",
        summary=(
            "Worker pauses past lease TTL, a second worker reclaims and finishes, "
            "then the zombie wakes up and tries a stale write."
        ),
        failure_mechanism=(
            "Without fencing tokens, the zombie overwrites the committed result and double-commits."
        ),
        run=_scenario_lease_expiry_zombie,
    ),
    FaultScenario(
        id="lost_ack_duplicate_delivery",
        title="Lost ACK & Duplicate Delivery",
        category="At-Least-Once Wire",
        summary=(
            "Completion commits on the store, the ACK drops on the wire, "
            "and the worker retries the same completion."
        ),
        failure_mechanism="Without idempotency keys, retries append duplicate side-effect commits.",
        run=_scenario_lost_ack_duplicate_delivery,
    ),
    FaultScenario(
        id="worker_crash_mid_step",
        title="Worker Crash Mid-Step",
        category="Crash Recovery",
        summary=(
            "Worker crashes mid-execution with a buffered partial write; "
            "another worker reclaims after lease expiry and completes."
        ),
        failure_mechanism=(
            "Without lease fencing and idempotency, late buffered writes "
            "corrupt the recovered result."
        ),
        run=_scenario_worker_crash_mid_step,
    ),
    FaultScenario(
        id="stale_fencing_token_race",
        title="Stale Fencing Token Race",
        category="Concurrency",
        summary=(
            "Three sequential leases issue tokens #1, #2, #3; "
            "all three workers submit out-of-order concurrent writes."
        ),
        failure_mechanism=(
            "Without monotonic token enforcement, older tokens overwrite newer commits."
        ),
        run=_scenario_stale_fencing_token_race,
    ),
    FaultScenario(
        id="poison_pill_retry_storm",
        title="Poison-Pill Retry Storm",
        category="Liveness & DLQ",
        summary=(
            "A malformed task fails on every attempt alongside healthy tasks; "
            "it must route to dead-letter without starving the queue."
        ),
        failure_mechanism=(
            "Without max-retry caps and DLQ routing, poison pills spin forever "
            "and leave tasks non-terminal."
        ),
        run=_scenario_poison_pill_retry_storm,
    ),
    FaultScenario(
        id="network_partition_split_brain",
        title="Network Partition Split-Brain",
        category="Distributed Split",
        summary=(
            "A brief partition isolates worker-A past lease TTL so worker-B takes over; "
            "both believe they hold the lease and write."
        ),
        failure_mechanism=(
            "Without fencing tokens on commit, both partitioned workers commit conflicting results."
        ),
        run=_scenario_network_partition_split_brain,
    ),
)

SCENARIO_ORDER: tuple[str, ...] = tuple(s.id for s in SCENARIO_LIST)
SCENARIOS: dict[str, FaultScenario] = {s.id: s for s in SCENARIO_LIST}
