# Multi-agent failure modes and what the queue does about each

Cemri et al. (2025), "Why Do Multi-Agent LLM Systems Fail?", sort failures from
real multi-agent traces into three groups: system design, inter-agent misalignment, and
task verification and termination. Most of the failures there come from coordination,
not from a weak model. This table lists the ones a shared work queue can actually prevent,
with the mechanism and the test that sets each failure up on purpose
(`tests/test_failure_modes.py`).

| Failure mode | Group | What happens without a guard | What the queue does | Test |
| --- | --- | --- | --- | --- |
| Duplicate work | Inter-agent misalignment | Two agents take the same task from the same snapshot and both do it | The claim compares the item version inside the lock; the second claim gets `ConflictError("stale_version")` | `test_duplicate_work_two_agents_claim_the_same_item` |
| Abandoned task | System design | An agent dies mid-task and nobody picks it up | Claims are leases; after expiry any agent can reclaim, and the audit log names the previous holder | `test_abandoned_task_a_crashed_agent_never_returns` |
| Stale overwrite | Inter-agent misalignment | A slow agent finishes after a takeover and overwrites the newer result | Completion needs the current fencing token; the old holder gets `LeaseLostError` | `test_stale_overwrite_a_slow_agent_finishes_after_takeover` |
| Step repetition | System design | A retry after a lost acknowledgement applies the same step twice | Completion is idempotent per token; the repeat logs `complete_duplicate` and changes nothing | `test_step_repetition_a_retry_after_a_lost_acknowledgement` |
| Endless loop | Verification and termination | QA and the writer bounce an item back and forth forever | A rework limit dead-letters the item with the last feedback | `test_endless_loop_qa_and_the_writer_never_agree` |
| Lost handoff | Inter-agent misalignment | An agent hands work to a stage name that no one serves (a typo), and the item waits forever | With a transition map, `complete()` raises `HandoffRejected`; the item keeps its stage, lease and artifacts, and the holder can retry correctly | `test_lost_handoff_to_a_stage_that_does_not_exist` |
| Skipped verification | Verification and termination | A stage hands straight to publish, or finishes, without passing QA | The transition map allows `summarize -> qa` only, and only QA can reach publish | `test_skipped_verification_work_cannot_bypass_qa` |
| Repeated illegal handoff | System design | A buggy handler retries the same illegal handoff until attempts run out | The agent treats `HandoffRejected` as permanent and dead-letters once, with the reason | `test_an_agent_that_hands_off_illegally_dead_letters_the_item_once` |
| Deadlock by design | System design | No agent in the pool serves a stage, so items stop there | `run_pipeline` refuses to start and names the uncovered stage | `test_deadlock_no_agent_serves_a_stage`, `test_runner_refuses_a_pool_that_cannot_finish` |
| Poison task | System design | One item crashes every agent that takes it | Attempts count across lease expiries; at `max_attempts` the item is dead-lettered | `test_poison_item_keeps_killing_agents` |
| Lost context | Inter-agent misalignment | The writer redoes the task without QA's reasons | QA feedback rides on the item and goes into the next writer prompt | `test_lost_context_qa_feedback_reaches_the_next_writer` |
| Unverifiable history | Verification and termination | Nobody can say who did what, or whether the record was edited | Every mutation goes to a hash-chained log; an edited record fails `verify-log` | `test_unverifiable_history_an_edited_audit_record` |

## Limits

- The queue cannot tell whether a stage did its job well. QA is the verifier here, and its
  checks are deterministic (length, term count, terms present in the source).
- Transition checks catch a handoff to the wrong stage, not a correct handoff with a wrong
  artifact.
- The guards cover coordination through this queue. Agents that talk to each other some
  other way are outside it.
