"""Data model: a queue item and the claim an agent receives for it."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

PENDING = "pending"
CLAIMED = "claimed"
DONE = "done"
DEAD = "dead"
TERMINAL = frozenset({DONE, DEAD})


@dataclass
class Item:
    """One unit of work that moves through the pipeline stages.

    ``version`` increases on every write and is the optimistic-locking token.
    ``lease_token`` is a fencing token: only the holder of the current token may complete.
    """

    id: str
    stage: str
    payload: dict[str, Any]
    status: str = PENDING
    version: int = 0
    artifacts: dict[str, Any] = field(default_factory=dict)
    claimed_by: str | None = None
    lease_token: str | None = None
    lease_expires_at: float | None = None
    attempts: int = 0
    rework_count: int = 0
    feedback: str | None = None
    not_before: float = 0.0
    completed_tokens: list[str] = field(default_factory=list)
    trail: list[dict[str, Any]] = field(default_factory=list)
    last_error: str | None = None

    @property
    def terminal(self) -> bool:
        return self.status in TERMINAL

    def lease_expired(self, now: float) -> bool:
        return (
            self.status == CLAIMED
            and self.lease_expires_at is not None
            and self.lease_expires_at <= now
        )

    def is_claimable(self, now: float) -> bool:
        """Pending and past any retry delay, or claimed with a lease that has expired."""
        if self.status == PENDING:
            return self.not_before <= now
        return self.lease_expired(now)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Item:
        return cls(**data)


@dataclass(frozen=True)
class Claim:
    """What a successful claim returns: the item snapshot plus the fencing token."""

    item: Item
    token: str
