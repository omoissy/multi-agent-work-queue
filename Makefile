PYTHON ?= python3
export PYTHONPATH := src

.PHONY: demo lab verify-replay check test lint typecheck no-suppressions one-clock fmt verify-log install-dev

## One command, no dependencies: run the 240-run seeded fault lab + sample 4-agent pipeline.
demo:
	$(PYTHON) -m agent_queue lab run --seeds 20 --out out/lab --json-out docs/data/lab_results.json
	$(PYTHON) -m agent_queue demo --out out

## Run only the seeded crash-and-replay fault-injection lab and regenerate dashboard data.
lab:
	$(PYTHON) -m agent_queue lab run --seeds 20 --out out/lab --json-out docs/data/lab_results.json

## Verify bit-for-bit deterministic replay across all adapters and fault scenarios.
verify-replay:
	$(PYTHON) -m agent_queue lab replay --verify-all

## Proof a change works end to end: run the demo + fault lab, then check outputs.
check: demo verify-replay
	$(PYTHON) -m agent_queue check out

test:
	$(PYTHON) -m pytest

lint: no-suppressions one-clock typecheck
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

typecheck:
	$(PYTHON) -m mypy

## Fix the cause instead of silencing the tool: no noqa or type: ignore anywhere.
no-suppressions:
	@if grep -rnE '#[[:space:]]*(noqa|type:[[:space:]]*ignore)' --include='*.py' src tests; then \
		echo "Remove the suppression above and fix what it hid."; exit 1; fi

## Time goes through agent_queue.clock, so tests can use FakeClock instead of waiting.
one-clock:
	@if grep -rnE '^[[:space:]]*(import time|from time import)' --include='*.py' src tests \
		| grep -v '^src/agent_queue/clock.py:'; then \
		echo "Use a Clock from agent_queue.clock (FakeClock in tests) instead of the time module."; \
		exit 1; fi

fmt:
	$(PYTHON) -m ruff check --fix .
	$(PYTHON) -m ruff format .

verify-log:
	$(PYTHON) -m agent_queue verify-log out/queue/audit.jsonl

install-dev:
	$(PYTHON) -m pip install -e ".[dev]"
