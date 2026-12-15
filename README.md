# agent-queue

[![CI](https://github.com/omoissy/multi-agent-work-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/omoissy/multi-agent-work-queue/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)
![Dependencies: none](https://img.shields.io/badge/runtime%20dependencies-none-brightgreen)
[![Code style: ruff](https://img.shields.io/badge/lint-ruff-261230.svg)](https://github.com/astral-sh/ruff)

A small, dependency-free pattern for letting **several worker agents share one task queue
without stepping on each other**: claims with leases, optimistic locking that rejects on
conflict and backs off, typed handoffs between pipeline stages, idempotent completion, and a
hash-chained audit log you can verify.

The demo runs four agents over a bundled sample of synthetic paper records (ingest,
summarize, quality-check, publish) with a deterministic mock LLM, so it runs offline and the
same way in CI.

```bash
make demo        # no install needed, standard library only
```

## The problem

Give two LLM agents the same to-do list and you get the usual distributed-systems failures,
just with more confident prose:

- Both agents pick the same task and do it twice (duplicate work, duplicate side effects).
- One agent crashes mid-task and nobody ever picks the task up again.
- A slow agent finishes after someone else already took over and overwrites the newer result.
- A retry after a lost acknowledgement applies the same step twice.
- Afterwards nobody can say who did what, or whether the record was edited.

- An agent hands work to a stage nobody serves, or skips QA on the way to publish.
- The agent pool has no one for one of the stages, so items stop there.

This repo shows small, testable answers to each one. [docs/failure-modes.md](docs/failure-modes.md)
maps twelve failure modes from a published taxonomy of multi-agent failures to the mechanism
that handles each and the test that triggers it.

## Quickstart

```bash
git clone https://github.com/omoissy/multi-agent-work-queue
cd multi-agent-work-queue
make demo                       # runs the pipeline, prints a summary, writes out/report.md
```

Example output from one run (counts such as conflicts depend on thread timing, so yours
will differ; the report always shows what that run actually did):

```text
agent-queue demo: 4 agents, 13 items, lease 0.6s, faults on
  finished in 1.25s: 12 done, 1 dead-lettered, 0 unfinished
  claims granted                  57
  claims rejected (conflict)      4
  leases expired and reclaimed    2
  stale completions rejected      1
  duplicate completions ignored   1
  stage handoffs                  39
  QA rework loops                 3
  retries scheduled               0
  simulated agent crashes         1
  lost acknowledgements           1
  dead-lettered items             1
  agent-1: 6 claims, 4 stage completions
  agent-2: 20 claims, 19 stage completions
  agent-3: 14 claims, 14 stage completions
  agent-4: 17 claims, 17 stage completions
  audit log: 135 records, hash chain OK
  report: out/report.md
```

Other commands:

```bash
make install-dev    # pytest + ruff
make test           # pytest
make check          # demo run, then check its output against the queue's guarantees
make lint           # ruff, mypy --strict, no-suppression check
make verify-log     # re-verify out/queue/audit.jsonl
python -m agent_queue demo --agents 2 --ttl 1.0 --no-faults
```

Each run writes `out/report.md` (outcome, coordination events, per-agent work, per-item path
through the pipeline, published digest, audit head hash), `out/papers/*.md` (published
entries) and `out/queue/` (item files and `audit.jsonl`).

## Architecture

```mermaid
flowchart LR
    subgraph Store["FileQueueStore (files + flock)"]
        Q[("items/ID.json<br/>version, stage, lease")]
        L[("audit.jsonl<br/>hash chain")]
    end
    A1[agent-1<br/>all stages] --- Store
    A2[agent-2<br/>ingest, summarize] --- Store
    A3[agent-3<br/>summarize, qa] --- Store
    A4[agent-4<br/>qa, publish] --- Store
    Store -. every mutation .-> L
```

```mermaid
flowchart LR
    I[ingest] --> S[summarize] --> QA[qa] --> P[publish] --> D((done))
    QA -- "problems + feedback" --> S
    I -- "bad input" --> X((dead letter))
    QA -- "rework limit" --> X
```

### Item lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending: enqueue
    pending --> claimed: claim (version matches)
    claimed --> pending: handoff / rework / retry after failure
    claimed --> claimed: lease expires, another agent reclaims
    claimed --> done: last stage completes
    claimed --> dead: permanent error, retries or rework exhausted
    done --> [*]
    dead --> [*]
```

## How claiming works

Every item is one JSON file with a `version` that increases on every write.

1. **Read.** An agent takes an unlocked snapshot of the items it can work on
   (`claimable(stages)`): pending items past any retry delay, plus items whose lease has expired.
2. **Claim with the version it saw.** `claim(item_id, agent, expected_version, ttl)` takes an
   exclusive `flock`, re-reads the item and compares versions *inside* the critical section.
   If another agent wrote in between, it raises `ConflictError("stale_version")`. If the item
   is held under a live lease, it raises `ConflictError("not_claimable")`.
3. **Back off and retry.** The loser sleeps for an exponentially growing, jittered delay
   (`Backoff`), re-reads and tries the next candidate.
4. **Winner gets a lease and a fencing token.** The token is derived from the item id, the new
   version and the agent name, so it changes on every claim.

```mermaid
sequenceDiagram
    participant A as agent-A
    participant B as agent-B
    participant S as store
    A->>S: read snapshot (item v3)
    B->>S: read snapshot (item v3)
    A->>S: claim(item, expected=3)
    S-->>A: lease + token (item is now v4)
    B->>S: claim(item, expected=3)
    S-->>B: ConflictError (stale_version)
    B->>B: back off, re-read, pick next item
    Note over A,S: A crashes. Lease expires.
    B->>S: claim(item, expected=4)
    S-->>B: new lease + new token (audit: lease_expired_reclaim)
    A->>S: complete(item, old token)
    S-->>A: LeaseLostError (audit: stale_completion_rejected)
    B->>S: complete(item, new token)
    S-->>B: handoff to next stage
```

**Completion is fenced and idempotent.** `complete()` only accepts the *current* token. A
superseded holder gets `LeaseLostError`. A repeat of an already-accepted completion (for
example after a lost acknowledgement) returns the current item and logs
`complete_duplicate` instead of advancing it twice.

## Design decisions

- **Optimistic locking over a held lock.** Agents do slow work (model calls) between read and
  write. A mutex held across that work would block everyone; a version check at claim time
  holds the lock for microseconds and makes conflicts explicit and countable.
- **Leases, not heartbeats-only.** A claim is a time-limited promise. If the holder vanishes,
  expiry makes the item claimable again with no coordinator. `renew()` is there for long tasks.
- **Fencing token on completion.** A slow agent that outlives its lease cannot overwrite the
  agent that took over.
- **At-least-once execution, idempotent handlers.** A lease can expire while a handler is
  still running, so a stage can run twice. Handlers here are pure functions of the item (the
  publish stage rewrites identical bytes), so the second run is harmless. Make yours the same.
- **Typed handoffs.** Each stage writes its own artifact (`artifacts["ingest"]`,
  `["summarize"]`, ...) and names the next stage. QA can send an item *back* with feedback;
  a rework limit dead-letters items that never converge.
- **A transition map for handoffs.** `FileQueueStore` requires `transitions=` and only accepts
  the handoffs the pipeline allows (`summarize -> qa`, `qa -> publish` or back to
  `summarize`). Any other handoff raises `HandoffRejected`, logs `handoff_rejected`, and
  leaves the item where it was. `enqueue` refuses a stage the map does not name. The runner
  also refuses an agent pool that leaves a stage unserved.
- **No model judges a model.** Quality checks are deterministic (length bounds, term count,
  every key term must appear in the source abstract).
- **Injectable clock and RNG.** Tests advance a `FakeClock` instead of sleeping, and backoff
  jitter is seeded, so the lease and backoff tests are deterministic.
- **Append-only, hash-chained audit log.** Each record includes the SHA-256 of the previous
  one. Editing, deleting or reordering anything but the tail is detected by `verify-log`.

## Trade-offs and limits

- **One machine.** Mutual exclusion is a POSIX `flock`, which works across threads and
  processes on one host. Across hosts you would swap the store for something with real
  compare-and-swap (a database row with a version column, Redis, DynamoDB conditional writes).
  The `FileQueueStore` interface is small on purpose.
- **Polling.** Agents poll for work. It is simple and robust; it is not the lowest latency.
- **Snapshot scans are O(items).** `claimable()` reads every item file. Fine for thousands,
  not millions.
- **The fencing token protects the queue, not the outside world.** If a stage has side effects
  elsewhere, those must be idempotent too.
- **Tamper-evident, not tamper-proof.** Anyone who can rewrite the whole file can rebuild a
  valid chain. Truncating the tail is invisible to the chain alone; record the head hash
  (the report prints it) somewhere else to catch that.
- **Lease length is a trade.** Short leases recover from crashes quickly but cause spurious
  reclaims when a handler is merely slow. The demo uses 0.6 s because its work takes
  milliseconds.

## Using a real model

The default is a deterministic mock, which also fails on purpose for roughly one record in
four (it omits key terms until QA sends feedback back), to exercise the rework loop.

To use any OpenAI-compatible chat endpoint instead:

```bash
export AGENT_QUEUE_LLM=openai
export AGENT_QUEUE_LLM_MODEL=<model name>
export AGENT_QUEUE_LLM_API_KEY=<key>
export AGENT_QUEUE_LLM_BASE_URL=https://api.openai.com/v1   # optional
make demo
```

The base URL must use https. Plain http is accepted only for `localhost`, `127.0.0.1` and
`::1`, because the API key is sent as a bearer token.

Real output is non-deterministic, so rework counts and retries will differ from the example.
CI never uses this path.

## How to extend

**Add a stage.** Add its name to `STAGES` in `src/agent_queue/stages.py`, write a handler
`(Item) -> StageOutcome`, register it in `build_handlers`, and give at least one agent that
stage in `runner.AGENT_STAGES`.

**Swap the data.** Point `RunConfig.sample` at your own JSONL (one object per line with an
`id`). Replace `ingest`/`summarize` with your own handlers.

**Write a new agent.** An agent is a loop around `store.claimable`, `store.claim`,
`store.complete` and `store.fail`; see `agent.py` (about 120 lines).

**Change the store.** Implement the same methods (`claim`, `complete`, `fail`, `renew`,
`enqueue`, `claimable`) over a database. Keep the contract: compare the version inside the
atomic write, and make completion idempotent per token.

**Inject failures.** `faults.py` scripts a crash, a stall past the lease, and a lost
acknowledgement. Add your own to check a new handler survives them.

## Tests

`make test` includes:

| Behaviour | Test file |
| --- | --- |
| Claim race: exactly one of 8 threads (and of 6 processes) wins | `test_claim_race.py` |
| Lease expiry, reclaim, fencing out the old holder, renew, poison items | `test_lease.py` |
| Handoff through all stages, QA rework with a limit | `test_handoff.py` |
| Idempotent completion and retry, backoff windows, dead-lettering | `test_idempotency.py` |
| Hash chain: edits, mid-log deletions and reordering fail verification; tail truncation still verifies and shows only as a changed head hash; long records; a torn final record is dropped and logged | `test_audit_log.py` |
| Random sequences of claims, handoffs, rework, failures, lease expiry, repeated completions and torn writes keep the chain intact and every finished item's path legal (Hypothesis) | `test_store_properties.py` |
| End to end with 4 threads and scripted failures; CLI; LLM adapters | `test_pipeline.py` |
| Backoff bounds and an agent backing off after a lost race | `test_backoff.py` |
| Item ids are matched in full; the LLM base URL must be https unless it is local | `test_validation.py` |
| One test per multi-agent failure mode: duplicate work, lost handoff, skipped QA, deadlocked pool, poison item, lost feedback, and more | `test_failure_modes.py` |

## Project layout

```text
src/agent_queue/
  store.py      FileQueueStore: claim, complete, fail, renew, audit hooks
  audit.py      hash-chained JSONL log and verifier
  agent.py      worker loop: claim, process, commit, back off
  stages.py     ingest -> summarize -> qa -> publish handlers
  llm.py        deterministic mock and optional OpenAI-compatible adapter
  faults.py     scripted crash / stall / lost-ack faults
  runner.py     threads, sample data, run summary from the audit log
  report.py     console summary and Markdown report
  data/         synthetic sample records
tests/          pytest suite
docs/           contributing notes and good first issues
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and [docs/good-first-issues.md](docs/good-first-issues.md).

## License

MIT, see [LICENSE](LICENSE). The sample records are synthetic and written for this repo.
