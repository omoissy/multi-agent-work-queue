from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from agent_queue import FakeClock, FileQueueStore
from agent_queue.stages import TRANSITIONS


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(tmp_path: Path, clock: FakeClock) -> FileQueueStore:
    return FileQueueStore(
        tmp_path / "queue", transitions=TRANSITIONS, clock=clock, max_attempts=3, max_rework=2
    )


def events(store: FileQueueStore, name: str) -> list[dict[str, Any]]:
    return [r for r in store.audit.read() if r["event"] == name]
