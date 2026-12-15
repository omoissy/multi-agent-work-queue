# Contributing

Thanks for taking a look. Small, focused changes are easiest to review.

## Setup

```bash
python -m venv .venv && . .venv/bin/activate
make install-dev
```

## Before you open a pull request

```bash
make lint     # ruff, mypy --strict, and a ban on noqa / type: ignore
make test     # pytest
make check    # demo run, then 6 PASS lines: log, finished, handoffs, output, dead letters, faults
```

`make fmt` applies ruff's fixes and formatting.

## Guidelines

- Keep the runtime dependency-free (standard library only). Dev tools are fine.
- Coordination behaviour needs a test. Use `FakeClock` instead of `time.sleep`, and a
  barrier for races, so the test is deterministic.
- Any number in the README or a report must come from a real run; do not hand-write metrics.
- New audit events should be added to the counted events in `report.py` if they matter to a
  run summary.
- Stage handlers must be idempotent: running one twice on the same item has to be harmless.

## Reporting bugs

Open an issue with the command you ran, the Python version, and `out/queue/audit.jsonl` if
the run produced one (it shows exactly what each agent did).
