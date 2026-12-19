# multi-agent-work-queue

A deterministic **seeded crash-and-replay fault-injection test lab** and hardened work queue for multi-agent coordination — built with Python standard library only (zero runtime dependencies).

**Live interactive trace replayer (phone & desktop):** https://omoissy.github.io/multi-agent-work-queue/

## Why this exists

Multi-agent pipelines rarely fail on the happy path. They fail when a worker stalls past its lease TTL and wakes up as a zombie, when a completion ACK drops on the wire and retries double-commit, when a worker crashes mid-step with buffered writes, or when a poison-pill task starves healthy work.

This repository ships:
1. A pluggable `QueueAdapter` protocol so any engineer can test their own SQLite, Postgres, Redis, or custom queue against the same fault suite.
2. Two reference adapters: a hardened `SQLiteLeaseQueue` (monotonic fencing tokens, idempotency-key deduplication, dead-letter routing, SHA-256 hash-chained audit log) and an intentionally naive `NaiveUnfencedQueue` control baseline.
3. Six deterministic, seeded fault-injection scenarios (`FakeClock` + seeded PRNG) verified against four hard invariants with bit-for-bit `state_hash` replay.
4. A file-backed 4-agent pipeline (`agent-queue demo` / `agent-queue check`) demonstrating leases, optimistic locking, handoffs, and torn-tail audit recovery.

## Architecture

```mermaid
flowchart LR
    S[Seeded Scenario + FakeClock] --> R[Fault Runner]
    R --> A1[SQLiteLeaseQueue<br/>Fencing + Idempotency + DLQ + SHA-256 Chain]
    R --> A2[NaiveUnfencedQueue<br/>Control Baseline]
    R --> A3[Custom QueueAdapter<br/>Redis / Postgres / Yours]
    A1 & A2 & A3 --> T[TraceRecorder<br/>JSONL + state_hash]
    T --> I[4 Hard Invariant Checkers]
    I --> M[ASCII Matrix & docs/data/lab_results.json]
    M --> UI[Interactive Replay Dashboard<br/>docs/index.html]
```

## Verified Fault Matrix (240 Seeded Runs)

Results below are generated directly from `make demo` (20 deterministic seeds per scenario × 6 fault scenarios × 2 adapters = 240 runs; 12/12 deterministic replays verified bit-for-bit):

| Fault Scenario | What It Injects | `SQLiteLeaseQueue` (Hardened) | `NaiveUnfencedQueue` (Baseline) |
| --- | --- | :---: | :---: |
| `lease_expiry_zombie` | Worker pauses past TTL; second worker reclaims & finishes; zombie sends stale write | **20/20 (100.0%)** | 0/20 (0.0%) |
| `lost_ack_duplicate_delivery` | Completion commits, ACK drops on wire, worker retries same completion | **20/20 (100.0%)** | 0/20 (0.0%) |
| `worker_crash_mid_step` | Worker crashes mid-step; recovery reclaims; delayed partial flush arrives late | **20/20 (100.0%)** | 0/20 (0.0%) |
| `stale_fencing_token_race` | Three leases issue tokens #1, #2, #3; out-of-order concurrent writes race | **20/20 (100.0%)** | 0/20 (0.0%) |
| `poison_pill_retry_storm` | Malformed task fails every attempt alongside healthy tasks; must DLQ without starvation | **20/20 (100.0%)** | 0/20 (0.0%) |
| `network_partition_split_brain` | Partition isolates worker A past TTL; worker B acquires lease; both submit writes | **20/20 (100.0%)** | 0/20 (0.0%) |
| **TOTAL** | **120 seeded runs per adapter** | **120/120 (100.0%)** | **0/120 (0.0%)** |

Per-invariant totals across 120 runs per adapter:

| Invariant | `SQLiteLeaseQueue` | `NaiveUnfencedQueue` |
| --- | :---: | :---: |
| `no_double_commit` (<= 1 commit per idempotency key) | **120/120** | 20/120 |
| `no_lost_tasks` (every enqueued task reaches `completed` or `dead_lettered`) | **120/120** | 100/120 |
| `no_stale_overwrite` (strictly monotonic fencing token on every accepted write) | **120/120** | 20/120 |
| `intact_audit_chain` (SHA-256 hash chain verifies with zero breaks) | **120/120** | 0/120 |

Hardened queue defense totals across 120 runs: **100 stale writes rejected**, **32 duplicate deliveries ignored**.

## Quickstart

Zero runtime dependencies (Python 3.11+ stdlib only):

```bash
git clone https://github.com/omoissy/multi-agent-work-queue.git
cd multi-agent-work-queue

# Run the 240-run seeded fault lab + 4-agent pipeline demo and regenerate docs/data/lab_results.json
make demo

# Verify bit-for-bit deterministic replay across all adapters and scenarios
make verify-replay

# Replay a single saved trace step by step
python3 -m agent_queue lab replay out/lab/sqlite_lease__lease_expiry_zombie__seed0.jsonl

# Or replay any (adapter, scenario, seed) directly
python3 -m agent_queue lab replay --adapter naive_unfenced --scenario network_partition_split_brain --seed 0
```

Run tests, strict type checks, and lint (requires dev extras):

```bash
pip install -e ".[dev]"
make test
make lint
make check
```

View the interactive replay dashboard locally:

```bash
python3 -m http.server 8000 --directory docs
# Open http://localhost:8000
```

## Plug In Your Own Queue

Implement `agent_queue.lab.QueueAdapter` to benchmark your own Redis, Postgres, SQLite, or custom coordinator against all 6 fault scenarios and 4 invariants:

```python
from agent_queue.clock import Clock
from agent_queue.lab import QueueAdapter, SCENARIO_ORDER, run_scenario


class MyQueueAdapter:
    name = "my_queue"

    def __init__(self, clock: Clock) -> None: ...
    def enqueue(self, task_id, payload, *, idempotency_key=None, max_retries=3): ...
    def claim(self, worker_id, lease_ttl): ...
    def complete(self, task_id, worker_id, fencing_token, result, *, idempotency_key=None): ...
    def fail(self, task_id, worker_id, fencing_token, error): ...
    def snapshot_tasks(self): ...
    def commit_log(self): ...
    def audit_log(self): ...
    def close(self): ...


for scenario in SCENARIO_ORDER:
    result = run_scenario(MyQueueAdapter, scenario, seed=0)
    print(scenario, "PASS" if result.passed else "FAIL", result.state_hash[:12])
```

## File-Backed 4-Agent Pipeline

The repository also includes the original file-backed multi-agent pipeline (`src/agent_queue/store.py`, `runner.py`, `audit.py`, `check.py`) with atomic rename optimistic locking, stage handoffs (`ingest -> summarize -> qa -> publish`), and torn-tail audit log recovery:

```bash
python3 -m agent_queue demo --out out
python3 -m agent_queue check out
python3 -m agent_queue verify-log out/queue/audit.jsonl
```

See [docs/failure-modes.md](docs/failure-modes.md) for detailed failure-mode notes and [CONTRIBUTING.md](CONTRIBUTING.md) for development rules (strict `mypy`, `ruff`, no lint/type suppressions, and all time routed through `agent_queue.clock`).

## License

MIT — see [LICENSE](LICENSE).
