"""Scripted failures for the demo and tests. Each fault fires once, the first time it matches."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field

CRASH = "crash"  # agent dies after claiming; the lease must expire and someone else reclaims
STALL = "stall"  # agent finishes after its lease expired; its completion must be rejected
LOSE_ACK = "lose_ack"  # completion commits but the agent never hears back and retries


class SimulatedCrash(Exception):
    """The agent process 'died' after claiming an item."""


class AckLost(Exception):
    """The store committed, but the acknowledgement never reached the agent."""


@dataclass
class FaultPlan:
    faults: dict[tuple[str, str], str] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def take(self, item_id: str, stage: str) -> str | None:
        with self._lock:
            return self.faults.pop((item_id, stage), None)


def demo_plan() -> FaultPlan:
    return FaultPlan(
        {
            ("p-003", "summarize"): CRASH,
            ("p-006", "qa"): STALL,
            ("p-009", "publish"): LOSE_ACK,
        }
    )
