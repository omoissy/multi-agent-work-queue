# Good first issues

Ideas that are small, self-contained and have a clear way to check them.

1. **Windows support for the lock.** `store.py` uses `fcntl.flock`. Add a `msvcrt.locking`
   fallback behind the same context manager and run the tests on a Windows CI job.
2. **Git-backed store.** Implement the same interface where each claim is a commit that
   changes an item file and a push that fails on non-fast-forward (that is the conflict).
   Keep `FileQueueStore` as the default.
3. **`agent-queue status` command.** Print item counts per stage and status, plus any items
   whose lease has expired, from an existing `out/queue/` directory.
4. **Lease heartbeat helper.** Add an optional background thread in `Agent` that calls
   `store.renew` while a handler is running, with a test that a slow handler is not reclaimed.
5. **Priority and delay.** Let `enqueue` take a priority and an earliest-start time, and
   order `claimable()` by them. Add tests for ordering and for not claiming early.
6. **HTML report.** Render `report.md` content as a single self-contained HTML page with the
   audit events as a timeline.
7. **Log anchoring.** Add `agent-queue verify-log --head <hash>` that also fails when the
   log's head hash differs from a known value (catches tail truncation).
8. **Index file for `claimable()`.** Avoid reading every item file on each poll by keeping a
   small per-stage index that is updated inside the same lock.
9. **More faults.** Add a fault that makes a handler raise a transient error N times, and
   assert the retry/backoff path and the dead-letter path in an end-to-end test.
10. **Second sample pipeline.** Add a data-ops example (for example validating and loading
    CSV rows) that reuses the store and agents with different stage handlers.
