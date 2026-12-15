"""File-backed queue store: optimistic locking, leases and an audit log.

Layout under ``root``::

    items/<id>.json   one JSON document per item (replaced atomically)
    audit.jsonl       hash-chained audit log
    .lock             advisory lock file guarding every mutation

Reads are lock-free (item files are replaced with ``os.replace``, so a reader sees either the
old or the new document). Every mutation takes an exclusive ``flock`` and re-checks the
caller's expectation inside the critical section, which is what makes the compare-and-swap
safe across threads and processes on the same machine. POSIX only.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import tempfile
from collections.abc import Collection, Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from agent_queue.audit import AuditLog
from agent_queue.clock import Clock, SystemClock
from agent_queue.errors import ConflictError, HandoffRejected, LeaseLostError, QueueError
from agent_queue.models import CLAIMED, DEAD, DONE, PENDING, Claim, Item

_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")


class FileQueueStore:
    def __init__(
        self,
        root: Path | str,
        *,
        transitions: Mapping[str, Collection[str | None]],
        clock: Clock | None = None,
        max_attempts: int = 3,
        max_rework: int = 2,
    ) -> None:
        """``transitions`` maps each stage to the next stages it may hand off to (``None``
        means finish). It is required: any other handoff raises :class:`HandoffRejected`,
        and :meth:`enqueue` refuses a stage the map does not name.
        """
        if not transitions:
            raise QueueError("transitions must name at least one stage")
        self.root = Path(root)
        self.transitions = {stage: frozenset(nxt) for stage, nxt in transitions.items()}
        self.clock: Clock = clock or SystemClock()
        self.max_attempts = max_attempts
        self.max_rework = max_rework
        self._items_dir = self.root / "items"
        self._items_dir.mkdir(parents=True, exist_ok=True)
        self._lock_path = self.root / ".lock"
        self.audit = AuditLog(self.root / "audit.jsonl")

    # -- plumbing ---------------------------------------------------------------------

    @contextmanager
    def _locked(self) -> Iterator[None]:
        with self._lock_path.open("a+") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fh, fcntl.LOCK_UN)

    def _path(self, item_id: str) -> Path:
        if not isinstance(item_id, str) or not _ID_RE.fullmatch(item_id):
            raise QueueError(f"invalid item id {item_id!r}")
        return self._items_dir / f"{item_id}.json"

    def _read(self, item_id: str) -> Item | None:
        try:
            return Item.from_dict(json.loads(self._path(item_id).read_text(encoding="utf-8")))
        except FileNotFoundError:
            return None

    def require(self, item_id: str) -> Item:
        """Like :meth:`get`, but raises :class:`QueueError` when the item does not exist."""
        item = self._read(item_id)
        if item is None:
            raise QueueError(f"unknown item {item_id!r}")
        return item

    def _write(self, item: Item) -> None:
        item.version += 1
        fd, tmp = tempfile.mkstemp(dir=self._items_dir, suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(item.to_dict(), fh, sort_keys=True)
        os.replace(tmp, self._path(item.id))

    def _log(self, actor: str, event: str, item_id: str | None, **data: Any) -> None:
        self.audit.append(self.clock.now(), actor, event, item_id, data)

    # -- reads ------------------------------------------------------------------------

    def get(self, item_id: str) -> Item | None:
        return self._read(item_id)

    def list_items(self) -> list[Item]:
        items = [
            Item.from_dict(json.loads(p.read_text(encoding="utf-8")))
            for p in sorted(self._items_dir.glob("*.json"))
        ]
        return items

    def all_terminal(self) -> bool:
        items = self.list_items()
        return bool(items) and all(i.terminal for i in items)

    def claimable(self, stages: Sequence[str]) -> list[Item]:
        """Items an agent handling ``stages`` could try to claim now.

        ``stages`` is in priority order: later pipeline stages first drains work in flight
        before starting new work. This is an unlocked snapshot, so the caller must still
        pass ``item.version`` to :meth:`claim`.
        """
        now = self.clock.now()
        rank = {stage: n for n, stage in enumerate(stages)}
        found = [i for i in self.list_items() if i.stage in rank and i.is_claimable(now)]
        return sorted(found, key=lambda i: (rank[i.stage], i.id))

    # -- mutations --------------------------------------------------------------------

    def enqueue(
        self, item_id: str, stage: str, payload: dict[str, Any], actor: str = "runner"
    ) -> Item:
        """Create an item. Idempotent: an existing id is returned unchanged."""
        if stage not in self.transitions:
            known = ", ".join(sorted(self.transitions))
            raise QueueError(f"unknown stage {stage!r}; stages: {known}")
        with self._locked():
            existing = self._read(item_id)
            if existing is not None:
                return existing
            item = Item(id=item_id, stage=stage, payload=payload)
            self._write(item)
            self._log(actor, "enqueue", item_id, stage=stage)
            return item

    def claim(self, item_id: str, agent: str, expected_version: int, ttl: float) -> Claim:
        """Take a lease on an item, but only if it is still at ``expected_version``.

        Raises :class:`ConflictError` if another agent wrote to the item since the caller
        read it, or if it is not claimable (held under a live lease, in backoff, finished).
        """
        with self._locked():
            now = self.clock.now()
            item = self.require(item_id)
            if item.version != expected_version:
                self._log(
                    agent,
                    "claim_conflict",
                    item_id,
                    reason="stale_version",
                    expected=expected_version,
                    actual=item.version,
                )
                raise ConflictError(item_id, "stale_version")
            if not item.is_claimable(now):
                self._log(agent, "claim_conflict", item_id, reason="not_claimable")
                raise ConflictError(item_id, "not_claimable")
            if item.attempts >= self.max_attempts:
                item.status = DEAD
                item.last_error = f"gave up after {item.attempts} attempts (leases expired)"
                self._clear_lease(item)
                self._write(item)
                self._log(agent, "dead_letter", item_id, reason=item.last_error)
                raise ConflictError(item_id, "dead_lettered")
            if item.status == CLAIMED:
                self._log(
                    agent,
                    "lease_expired_reclaim",
                    item_id,
                    previous_holder=item.claimed_by,
                    expired_at=round(item.lease_expires_at or 0.0, 6),
                )
            item.attempts += 1
            item.status = CLAIMED
            item.claimed_by = agent
            item.lease_expires_at = now + ttl
            # Version is bumped by _write; derive the token from the version it will have.
            item.lease_token = self._token(item.id, item.version + 1, agent)
            self._write(item)
            self._log(
                agent,
                "claim",
                item_id,
                stage=item.stage,
                attempt=item.attempts,
                lease_expires_at=round(item.lease_expires_at, 6),
            )
            return Claim(item=item, token=item.lease_token)

    def renew(self, item_id: str, token: str, agent: str, ttl: float) -> Item:
        """Extend a lease the caller still holds (a heartbeat for long-running work)."""
        with self._locked():
            item = self.require(item_id)
            self._check_holder(item, token, agent)
            item.lease_expires_at = self.clock.now() + ttl
            self._write(item)
            self._log(agent, "lease_renewed", item_id, lease_expires_at=item.lease_expires_at)
            return item

    def complete(
        self,
        item_id: str,
        token: str,
        agent: str,
        result: dict[str, Any],
        next_stage: str | None,
        *,
        feedback: str | None = None,
        rework: bool = False,
    ) -> Item:
        """Finish the current stage and hand the item to ``next_stage`` (or finish it).

        Idempotent per lease token: a repeated call with a token that already completed
        returns the current item without advancing it again. A call with a token that has
        been superseded raises :class:`LeaseLostError`.
        """
        with self._locked():
            item = self.require(item_id)
            if token in item.completed_tokens:
                self._log(agent, "complete_duplicate", item_id, stage=item.stage)
                return item
            self._check_holder(item, token, agent)
            stage = item.stage
            if next_stage not in self.transitions.get(stage, frozenset()):
                self._log(agent, "handoff_rejected", item_id, from_stage=stage, to_stage=next_stage)
                raise HandoffRejected(item_id, stage, next_stage)
            item.artifacts[stage] = result
            item.completed_tokens.append(token)
            item.attempts = 0
            self._clear_lease(item)
            outcome = "handoff"
            if next_stage is None:
                item.status = DONE
                item.feedback = None
                outcome = "complete"
                self._log(agent, "complete", item_id, stage=stage)
            elif rework:
                item.rework_count += 1
                if item.rework_count > self.max_rework:
                    item.status = DEAD
                    item.last_error = f"rework limit ({self.max_rework}) exceeded: {feedback}"
                    outcome = "dead"
                    self._log(agent, "dead_letter", item_id, reason=item.last_error)
                else:
                    item.stage, item.status, item.feedback = next_stage, PENDING, feedback
                    outcome = "rework"
                    self._log(
                        agent,
                        "rework",
                        item_id,
                        from_stage=stage,
                        to_stage=next_stage,
                        count=item.rework_count,
                        feedback=feedback,
                    )
            else:
                item.stage, item.status, item.feedback = next_stage, PENDING, None
                self._log(agent, "handoff", item_id, from_stage=stage, to_stage=next_stage)
            item.trail.append({"stage": stage, "agent": agent, "outcome": outcome})
            self._write(item)
            return item

    def fail(
        self,
        item_id: str,
        token: str,
        agent: str,
        error: str,
        *,
        permanent: bool = False,
        retry_delay: float = 0.0,
    ) -> Item:
        """Report a failed attempt: schedule a retry, or dead-letter when out of attempts."""
        with self._locked():
            item = self.require(item_id)
            self._check_holder(item, token, agent)
            item.last_error = error
            stage = item.stage
            self._clear_lease(item)
            if permanent or item.attempts >= self.max_attempts:
                item.status = DEAD
                outcome = "dead"
                self._log(agent, "dead_letter", item_id, stage=stage, reason=error)
            else:
                item.status = PENDING
                item.not_before = self.clock.now() + retry_delay
                outcome = "retry"
                self._log(
                    agent,
                    "retry_scheduled",
                    item_id,
                    stage=stage,
                    attempt=item.attempts,
                    delay=round(retry_delay, 6),
                    error=error,
                )
            item.trail.append({"stage": stage, "agent": agent, "outcome": outcome})
            self._write(item)
            return item

    def log_event(self, actor: str, event: str, item_id: str | None = None, **data: Any) -> None:
        """Append an agent-side event (crash, lost acknowledgement) to the audit log."""
        with self._locked():
            self._log(actor, event, item_id, **data)

    # -- helpers ----------------------------------------------------------------------

    @staticmethod
    def _token(item_id: str, version: int, agent: str) -> str:
        return hashlib.sha256(f"{item_id}|{version}|{agent}".encode()).hexdigest()[:16]

    @staticmethod
    def _clear_lease(item: Item) -> None:
        item.claimed_by = None
        item.lease_token = None
        item.lease_expires_at = None

    def _check_holder(self, item: Item, token: str, agent: str) -> None:
        if item.status != CLAIMED or item.lease_token != token:
            self._log(
                agent,
                "stale_completion_rejected",
                item.id,
                status=item.status,
                current_holder=item.claimed_by,
            )
            raise LeaseLostError(item.id)
