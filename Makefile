PYTHON ?= python3
export PYTHONPATH := src

.PHONY: demo test lint fmt verify-log install-dev

## One command, no dependencies: run 4 agents over the bundled sample data.
demo:
	$(PYTHON) -m agent_queue demo --out out

test:
	$(PYTHON) -m pytest

lint:
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

fmt:
	$(PYTHON) -m ruff check --fix .
	$(PYTHON) -m ruff format .

verify-log:
	$(PYTHON) -m agent_queue verify-log out/queue/audit.jsonl

install-dev:
	$(PYTHON) -m pip install -e ".[dev]"
