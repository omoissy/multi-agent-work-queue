"""Exceptions raised by the queue and by stage handlers."""

from __future__ import annotations


class QueueError(Exception):
    """Base class for queue errors."""


class ConflictError(QueueError):
    """A claim was rejected: another agent changed the item first, or it is not claimable.

    ``reason`` is one of ``stale_version``, ``not_claimable`` or ``dead_lettered``.
    """

    def __init__(self, item_id: str, reason: str) -> None:
        super().__init__(f"claim on {item_id!r} rejected: {reason}")
        self.item_id = item_id
        self.reason = reason


class LeaseLostError(QueueError):
    """The caller no longer holds the lease (it expired and the item was reclaimed)."""

    def __init__(self, item_id: str) -> None:
        super().__init__(f"lease on {item_id!r} is no longer held by the caller")
        self.item_id = item_id


class HandoffRejected(QueueError):
    """A completion named a next stage the pipeline does not allow from the current stage.

    The item is left as it was, still leased to the caller, so nothing is lost or skipped.
    """

    def __init__(self, item_id: str, from_stage: str, to_stage: str | None) -> None:
        target = "finish" if to_stage is None else repr(to_stage)
        super().__init__(f"handoff of {item_id!r} from {from_stage!r} to {target} is not allowed")
        self.item_id = item_id
        self.from_stage = from_stage
        self.to_stage = to_stage


class PermanentError(Exception):
    """Raised by a stage handler for input that retrying cannot fix. Dead-letters the item."""
