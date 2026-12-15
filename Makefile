PYTHON ?= python3
export PYTHONPATH := src

.PHONY: demo check test lint typecheck no-suppressions fmt verify-log install-dev

## One command, no dependencies: run 4 agents over the bundled sample data.
demo:
	$(PYTHON) -m agent_queue demo --out out

## Proof a change works end to end: run the demo, then check what it left on disk.
check: demo
	$(PYTHON) -m agent_queue check out

test:
	$(PYTHON) -m pytest

lint: no-suppressions typecheck
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

typecheck:
	$(PYTHON) -m mypy

## Fix the cause instead of silencing the tool: no noqa or type: ignore anywhere.
no-suppressions:
	@if grep -rnE '#[[:space:]]*(noqa|type:[[:space:]]*ignore)' --include='*.py' src tests; then \
		echo "Remove the suppression above and fix what it hid."; exit 1; fi

fmt:
	$(PYTHON) -m ruff check --fix .
	$(PYTHON) -m ruff format .

verify-log:
	$(PYTHON) -m agent_queue verify-log out/queue/audit.jsonl

install-dev:
	$(PYTHON) -m pip install -e ".[dev]"
