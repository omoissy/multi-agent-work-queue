"""A file-backed work queue for coordinating several worker agents."""

from agent_queue.agent import Agent
from agent_queue.audit import AuditLog, VerifyResult
from agent_queue.clock import Clock, FakeClock, SystemClock
from agent_queue.errors import (
    ConflictError,
    HandoffRejected,
    LeaseLostError,
    PermanentError,
    QueueError,
)
from agent_queue.models import Claim, Item
from agent_queue.store import FileQueueStore

__version__ = "0.1.0"

__all__ = [
    "Agent",
    "AuditLog",
    "Claim",
    "Clock",
    "ConflictError",
    "FakeClock",
    "FileQueueStore",
    "HandoffRejected",
    "Item",
    "LeaseLostError",
    "PermanentError",
    "QueueError",
    "SystemClock",
    "VerifyResult",
    "__version__",
]
