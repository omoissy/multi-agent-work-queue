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


class PermanentError(Exception):
    """Raised by a stage handler for input that retrying cannot fix. Dead-letters the item."""
