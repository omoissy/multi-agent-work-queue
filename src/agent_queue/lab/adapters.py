"""Pluggable QueueAdapter protocol and reference implementations.

Any external work queue (SQLite, Postgres, Redis, or custom) can implement
QueueAdapter and run through the exact same seeded fault-injection suite.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from agent_queue.clock import Clock, FakeClock

STATUS_PENDING = "pending"
STATUS_CLAIMED = "claimed"
STATUS_COMPLETED = "completed"
STATUS_DEAD_LETTERED = "dead_lettered"
TERMINAL_STATUSES = frozenset({STATUS_COMPLETED, STATUS_DEAD_LETTERED})

GENESIS_HASH = "0" * 64


def compute_audit_hash(
    *,
    seq: int,
    timestamp: float,
    event: str,
    task_id: str,
    worker_id: str | None,
    fencing_token: int,
    detail: dict[str, Any],
    prev_hash: str,
) -> str:
    """Compute canonical SHA-256 hash for one audit chain entry."""
    body = {
        "seq": seq,
        "timestamp": round(timestamp, 6),
        "event": event,
        "task_id": task_id,
        "worker_id": worker_id,
        "fencing_token": fencing_token,
        "detail": detail,
        "prev_hash": prev_hash,
    }
    raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def hash_payload(payload: dict[str, Any]) -> str:
    """Return a short deterministic SHA-256 digest of a JSON-serializable payload."""
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


@dataclass(frozen=True)
class TaskRecord:
    task_id: str
    payload: dict[str, Any]
    idempotency_key: str
    status: str
    claimed_by: str | None
    fencing_token: int
    lease_expires_at: float | None
    attempts: int
    max_retries: int
    result: dict[str, Any] | None
    last_error: str | None


@dataclass(frozen=True)
class LeaseClaim:
    task_id: str
    worker_id: str
    fencing_token: int
    lease_expires_at: float
    idempotency_key: str
    attempt: int
    payload: dict[str, Any]


@dataclass(frozen=True)
class CommitRecord:
    commit_seq: int
    task_id: str
    idempotency_key: str
    worker_id: str
    fencing_token: int
    payload_hash: str
    committed_at: float


@dataclass(frozen=True)
class CompleteResult:
    outcome: str
    reason: str
    fencing_token: int
    current_token: int


@dataclass(frozen=True)
class AuditEntry:
    seq: int
    timestamp: float
    event: str
    task_id: str
    worker_id: str | None
    fencing_token: int
    detail: dict[str, Any]
    prev_hash: str
    entry_hash: str


class QueueAdapter(Protocol):
    """Minimal contract any work queue implements to enter the fault-injection lab."""

    @property
    def name(self) -> str: ...

    def enqueue(
        self,
        task_id: str,
        payload: dict[str, Any],
        *,
        idempotency_key: str | None = None,
        max_retries: int = 3,
    ) -> TaskRecord: ...

    def claim(self, worker_id: str, lease_ttl: float) -> LeaseClaim | None: ...

    def complete(
        self,
        task_id: str,
        worker_id: str,
        fencing_token: int,
        result: dict[str, Any],
        *,
        idempotency_key: str | None = None,
    ) -> CompleteResult: ...

    def fail(
        self,
        task_id: str,
        worker_id: str,
        fencing_token: int,
        error: str,
    ) -> str: ...

    def snapshot_tasks(self) -> list[TaskRecord]: ...

    def commit_log(self) -> list[CommitRecord]: ...

    def audit_log(self) -> list[AuditEntry]: ...

    def close(self) -> None: ...


class SQLiteLeaseQueue:
    """Hardened SQLite work queue with monotonic fencing tokens, idempotency keys,
    dead-letter routing, and a SHA-256 hash-chained audit log.
    """

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        *,
        clock: Clock | None = None,
    ) -> None:
        self._clock: Clock = clock if clock is not None else FakeClock()
        self._db_path = str(db_path)
        self._conn = sqlite3.connect(self._db_path, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        if self._db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._init_schema()

    @property
    def name(self) -> str:
        return "sqlite_lease"

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS tasks (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT UNIQUE NOT NULL,
                payload_json TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                status TEXT NOT NULL,
                claimed_by TEXT,
                fencing_token INTEGER NOT NULL DEFAULT 0,
                lease_expires_at REAL,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                result_json TEXT,
                last_error TEXT
            );

            CREATE TABLE IF NOT EXISTS token_counter (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                next_token INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO token_counter (id, next_token) VALUES (1, 1);

            CREATE TABLE IF NOT EXISTS commits (
                commit_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT NOT NULL,
                idempotency_key TEXT UNIQUE NOT NULL,
                worker_id TEXT NOT NULL,
                fencing_token INTEGER NOT NULL,
                payload_hash TEXT NOT NULL,
                committed_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS audit_log (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp REAL NOT NULL,
                event TEXT NOT NULL,
                task_id TEXT NOT NULL,
                worker_id TEXT,
                fencing_token INTEGER NOT NULL,
                detail_json TEXT NOT NULL,
                prev_hash TEXT NOT NULL,
                entry_hash TEXT NOT NULL
            );
            """
        )

    def _next_fencing_token(self) -> int:
        row = self._conn.execute("SELECT next_token FROM token_counter WHERE id = 1").fetchone()
        assert row is not None
        token = int(row["next_token"])
        self._conn.execute("UPDATE token_counter SET next_token = ? WHERE id = 1", (token + 1,))
        return token

    def _append_audit(
        self,
        *,
        event: str,
        task_id: str,
        worker_id: str | None,
        fencing_token: int,
        detail: dict[str, Any],
    ) -> None:
        last = self._conn.execute(
            "SELECT seq, entry_hash FROM audit_log ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        if last is None:
            next_seq = 1
            prev_hash = GENESIS_HASH
        else:
            next_seq = int(last["seq"]) + 1
            prev_hash = str(last["entry_hash"])
        now = self._clock.now()
        entry_hash = compute_audit_hash(
            seq=next_seq,
            timestamp=now,
            event=event,
            task_id=task_id,
            worker_id=worker_id,
            fencing_token=fencing_token,
            detail=detail,
            prev_hash=prev_hash,
        )
        self._conn.execute(
            """
            INSERT INTO audit_log
                (seq, timestamp, event, task_id, worker_id, fencing_token,
                 detail_json, prev_hash, entry_hash)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                next_seq,
                now,
                event,
                task_id,
                worker_id,
                fencing_token,
                json.dumps(detail, sort_keys=True),
                prev_hash,
                entry_hash,
            ),
        )

    def _row_to_task(self, row: sqlite3.Row) -> TaskRecord:
        result_raw = row["result_json"]
        return TaskRecord(
            task_id=str(row["task_id"]),
            payload=json.loads(str(row["payload_json"])),
            idempotency_key=str(row["idempotency_key"]),
            status=str(row["status"]),
            claimed_by=str(row["claimed_by"]) if row["claimed_by"] is not None else None,
            fencing_token=int(row["fencing_token"]),
            lease_expires_at=(
                float(row["lease_expires_at"]) if row["lease_expires_at"] is not None else None
            ),
            attempts=int(row["attempts"]),
            max_retries=int(row["max_retries"]),
            result=json.loads(str(result_raw)) if result_raw is not None else None,
            last_error=str(row["last_error"]) if row["last_error"] is not None else None,
        )

    def enqueue(
        self,
        task_id: str,
        payload: dict[str, Any],
        *,
        idempotency_key: str | None = None,
        max_retries: int = 3,
    ) -> TaskRecord:
        idem = idempotency_key if idempotency_key is not None else f"idem:{task_id}"
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute(
                """
                INSERT INTO tasks
                    (task_id, payload_json, idempotency_key, status, max_retries)
                VALUES (?, ?, ?, ?, ?)
                """,
                (task_id, json.dumps(payload, sort_keys=True), idem, STATUS_PENDING, max_retries),
            )
            self._append_audit(
                event="enqueued",
                task_id=task_id,
                worker_id=None,
                fencing_token=0,
                detail={"idempotency_key": idem, "max_retries": max_retries},
            )
            row = self._conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            assert row is not None
            self._conn.execute("COMMIT")
            return self._row_to_task(row)
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def claim(self, worker_id: str, lease_ttl: float) -> LeaseClaim | None:
        now = self._clock.now()
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = ?
                   OR (status = ? AND lease_expires_at <= ?)
                ORDER BY attempts ASC, seq ASC
                LIMIT 1
                """,
                (STATUS_PENDING, STATUS_CLAIMED, now),
            ).fetchone()
            if row is None:
                self._conn.execute("COMMIT")
                return None

            reclaimed = str(row["status"]) == STATUS_CLAIMED
            prev_owner = str(row["claimed_by"]) if row["claimed_by"] is not None else None
            prev_token = int(row["fencing_token"])
            task_id = str(row["task_id"])
            attempts = int(row["attempts"]) + 1
            max_retries = int(row["max_retries"])

            if attempts > max_retries:
                self._conn.execute(
                    """
                    UPDATE tasks
                    SET status = ?, claimed_by = NULL, lease_expires_at = NULL,
                        last_error = ?
                    WHERE task_id = ?
                    """,
                    (STATUS_DEAD_LETTERED, "max_retries_exceeded_on_reclaim", task_id),
                )
                self._append_audit(
                    event="dead_lettered",
                    task_id=task_id,
                    worker_id=worker_id,
                    fencing_token=prev_token,
                    detail={"reason": "max_retries_exceeded_on_reclaim", "attempts": attempts - 1},
                )
                self._conn.execute("COMMIT")
                return self.claim(worker_id, lease_ttl)

            token = self._next_fencing_token()
            expires_at = now + lease_ttl
            self._conn.execute(
                """
                UPDATE tasks
                SET status = ?, claimed_by = ?, fencing_token = ?,
                    lease_expires_at = ?, attempts = ?
                WHERE task_id = ?
                """,
                (STATUS_CLAIMED, worker_id, token, expires_at, attempts, task_id),
            )
            self._append_audit(
                event="lease_reclaimed" if reclaimed else "claimed",
                task_id=task_id,
                worker_id=worker_id,
                fencing_token=token,
                detail={
                    "attempt": attempts,
                    "lease_expires_at": round(expires_at, 6),
                    "previous_owner": prev_owner,
                    "previous_token": prev_token,
                },
            )
            self._conn.execute("COMMIT")
            return LeaseClaim(
                task_id=task_id,
                worker_id=worker_id,
                fencing_token=token,
                lease_expires_at=expires_at,
                idempotency_key=str(row["idempotency_key"]),
                attempt=attempts,
                payload=json.loads(str(row["payload_json"])),
            )
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def complete(
        self,
        task_id: str,
        worker_id: str,
        fencing_token: int,
        result: dict[str, Any],
        *,
        idempotency_key: str | None = None,
    ) -> CompleteResult:
        now = self._clock.now()
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if row is None:
                self._conn.execute("COMMIT")
                return CompleteResult("not_found", "unknown task", fencing_token, 0)

            current_token = int(row["fencing_token"])
            current_owner = str(row["claimed_by"]) if row["claimed_by"] is not None else None
            status = str(row["status"])
            idem = idempotency_key if idempotency_key is not None else str(row["idempotency_key"])

            existing_commit = self._conn.execute(
                "SELECT fencing_token, worker_id FROM commits WHERE idempotency_key = ?",
                (idem,),
            ).fetchone()
            if existing_commit is not None:
                committed_token = int(existing_commit["fencing_token"])
                committed_worker = str(existing_commit["worker_id"])
                if fencing_token < committed_token or worker_id != committed_worker:
                    self._append_audit(
                        event="stale_rejected",
                        task_id=task_id,
                        worker_id=worker_id,
                        fencing_token=fencing_token,
                        detail={
                            "reason": "stale_token_after_commit",
                            "committed_token": committed_token,
                            "committed_worker": committed_worker,
                        },
                    )
                    self._conn.execute("COMMIT")
                    return CompleteResult(
                        "stale_rejected",
                        f"stale token {fencing_token} < committed {committed_token}",
                        fencing_token,
                        current_token,
                    )
                self._append_audit(
                    event="duplicate_ignored",
                    task_id=task_id,
                    worker_id=worker_id,
                    fencing_token=fencing_token,
                    detail={"idempotency_key": idem, "reason": "already_committed"},
                )
                self._conn.execute("COMMIT")
                return CompleteResult(
                    "duplicate_ignored",
                    "idempotent replay ignored",
                    fencing_token,
                    current_token,
                )

            if (
                status != STATUS_CLAIMED
                or current_token != fencing_token
                or current_owner != worker_id
            ):
                self._append_audit(
                    event="stale_rejected",
                    task_id=task_id,
                    worker_id=worker_id,
                    fencing_token=fencing_token,
                    detail={
                        "reason": "fencing_token_or_owner_mismatch",
                        "current_token": current_token,
                        "current_owner": current_owner,
                        "status": status,
                    },
                )
                self._conn.execute("COMMIT")
                return CompleteResult(
                    "stale_rejected",
                    f"token {fencing_token} rejected (current={current_token}, "
                    f"owner={current_owner})",
                    fencing_token,
                    current_token,
                )

            self._conn.execute(
                """
                INSERT INTO commits
                    (task_id, idempotency_key, worker_id, fencing_token, payload_hash, committed_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (task_id, idem, worker_id, fencing_token, hash_payload(result), now),
            )
            self._conn.execute(
                """
                UPDATE tasks
                SET status = ?, result_json = ?, lease_expires_at = NULL
                WHERE task_id = ?
                """,
                (STATUS_COMPLETED, json.dumps(result, sort_keys=True), task_id),
            )
            self._append_audit(
                event="completed",
                task_id=task_id,
                worker_id=worker_id,
                fencing_token=fencing_token,
                detail={"idempotency_key": idem, "payload_hash": hash_payload(result)},
            )
            self._conn.execute("COMMIT")
            return CompleteResult("accepted", "committed", fencing_token, current_token)
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def fail(
        self,
        task_id: str,
        worker_id: str,
        fencing_token: int,
        error: str,
    ) -> str:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if row is None:
                self._conn.execute("COMMIT")
                return "stale_rejected"
            current_token = int(row["fencing_token"])
            current_owner = str(row["claimed_by"]) if row["claimed_by"] is not None else None
            if (
                str(row["status"]) != STATUS_CLAIMED
                or current_token != fencing_token
                or current_owner != worker_id
            ):
                self._append_audit(
                    event="stale_rejected",
                    task_id=task_id,
                    worker_id=worker_id,
                    fencing_token=fencing_token,
                    detail={"reason": "stale_fail_rejected", "current_token": current_token},
                )
                self._conn.execute("COMMIT")
                return "stale_rejected"

            attempts = int(row["attempts"])
            max_retries = int(row["max_retries"])
            if attempts >= max_retries:
                self._conn.execute(
                    """
                    UPDATE tasks
                    SET status = ?, claimed_by = NULL, lease_expires_at = NULL, last_error = ?
                    WHERE task_id = ?
                    """,
                    (STATUS_DEAD_LETTERED, error, task_id),
                )
                self._append_audit(
                    event="dead_lettered",
                    task_id=task_id,
                    worker_id=worker_id,
                    fencing_token=fencing_token,
                    detail={"error": error, "attempts": attempts, "max_retries": max_retries},
                )
                self._conn.execute("COMMIT")
                return "dead_lettered"

            self._conn.execute(
                """
                UPDATE tasks
                SET status = ?, claimed_by = NULL, lease_expires_at = NULL, last_error = ?
                WHERE task_id = ?
                """,
                (STATUS_PENDING, error, task_id),
            )
            self._append_audit(
                event="failed",
                task_id=task_id,
                worker_id=worker_id,
                fencing_token=fencing_token,
                detail={"error": error, "attempts": attempts, "max_retries": max_retries},
            )
            self._conn.execute("COMMIT")
            return "requeued"
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def snapshot_tasks(self) -> list[TaskRecord]:
        rows = self._conn.execute("SELECT * FROM tasks ORDER BY seq ASC").fetchall()
        return [self._row_to_task(r) for r in rows]

    def commit_log(self) -> list[CommitRecord]:
        rows = self._conn.execute("SELECT * FROM commits ORDER BY commit_seq ASC").fetchall()
        return [
            CommitRecord(
                commit_seq=int(r["commit_seq"]),
                task_id=str(r["task_id"]),
                idempotency_key=str(r["idempotency_key"]),
                worker_id=str(r["worker_id"]),
                fencing_token=int(r["fencing_token"]),
                payload_hash=str(r["payload_hash"]),
                committed_at=float(r["committed_at"]),
            )
            for r in rows
        ]

    def audit_log(self) -> list[AuditEntry]:
        rows = self._conn.execute("SELECT * FROM audit_log ORDER BY seq ASC").fetchall()
        return [
            AuditEntry(
                seq=int(r["seq"]),
                timestamp=float(r["timestamp"]),
                event=str(r["event"]),
                task_id=str(r["task_id"]),
                worker_id=str(r["worker_id"]) if r["worker_id"] is not None else None,
                fencing_token=int(r["fencing_token"]),
                detail=json.loads(str(r["detail_json"])),
                prev_hash=str(r["prev_hash"]),
                entry_hash=str(r["entry_hash"]),
            )
            for r in rows
        ]

    def close(self) -> None:
        self._conn.close()


class NaiveUnfencedQueue:
    """Intentionally naive baseline queue with no fencing checks, no idempotency
    deduplication, no dead-letter routing, and no cryptographic audit chain.

    Exists as the control arm to demonstrate why lease fencing, idempotency keys,
    DLQ routing, and tamper-evident audit logs are required under faults.
    """

    def __init__(self, *, clock: Clock | None = None) -> None:
        self._clock: Clock = clock if clock is not None else FakeClock()
        self._tasks: dict[str, dict[str, Any]] = {}
        self._order: list[str] = []
        self._commits: list[CommitRecord] = []
        self._audit: list[AuditEntry] = []
        self._next_token = 1

    @property
    def name(self) -> str:
        return "naive_unfenced"

    def _log(
        self,
        *,
        event: str,
        task_id: str,
        worker_id: str | None,
        fencing_token: int,
        detail: dict[str, Any],
    ) -> None:
        self._audit.append(
            AuditEntry(
                seq=len(self._audit) + 1,
                timestamp=self._clock.now(),
                event=event,
                task_id=task_id,
                worker_id=worker_id,
                fencing_token=fencing_token,
                detail=detail,
                prev_hash="",
                entry_hash="",
            )
        )

    def _to_record(self, raw: dict[str, Any]) -> TaskRecord:
        return TaskRecord(
            task_id=str(raw["task_id"]),
            payload=dict(raw["payload"]),
            idempotency_key=str(raw["idempotency_key"]),
            status=str(raw["status"]),
            claimed_by=str(raw["claimed_by"]) if raw["claimed_by"] is not None else None,
            fencing_token=int(raw["fencing_token"]),
            lease_expires_at=(
                float(raw["lease_expires_at"]) if raw["lease_expires_at"] is not None else None
            ),
            attempts=int(raw["attempts"]),
            max_retries=int(raw["max_retries"]),
            result=dict(raw["result"]) if raw["result"] is not None else None,
            last_error=str(raw["last_error"]) if raw["last_error"] is not None else None,
        )

    def enqueue(
        self,
        task_id: str,
        payload: dict[str, Any],
        *,
        idempotency_key: str | None = None,
        max_retries: int = 3,
    ) -> TaskRecord:
        idem = idempotency_key if idempotency_key is not None else f"idem:{task_id}"
        raw: dict[str, Any] = {
            "task_id": task_id,
            "payload": dict(payload),
            "idempotency_key": idem,
            "status": STATUS_PENDING,
            "claimed_by": None,
            "fencing_token": 0,
            "lease_expires_at": None,
            "attempts": 0,
            "max_retries": max_retries,
            "result": None,
            "last_error": None,
        }
        self._tasks[task_id] = raw
        self._order.append(task_id)
        self._log(
            event="enqueued",
            task_id=task_id,
            worker_id=None,
            fencing_token=0,
            detail={"idempotency_key": idem},
        )
        return self._to_record(raw)

    def claim(self, worker_id: str, lease_ttl: float) -> LeaseClaim | None:
        now = self._clock.now()
        for tid in self._order:
            raw = self._tasks[tid]
            is_pending = raw["status"] == STATUS_PENDING
            is_expired = (
                raw["status"] == STATUS_CLAIMED
                and raw["lease_expires_at"] is not None
                and float(raw["lease_expires_at"]) <= now
            )
            if is_pending or is_expired:
                token = self._next_token
                self._next_token += 1
                raw["status"] = STATUS_CLAIMED
                raw["claimed_by"] = worker_id
                raw["fencing_token"] = token
                raw["lease_expires_at"] = now + lease_ttl
                raw["attempts"] = int(raw["attempts"]) + 1
                self._log(
                    event="lease_reclaimed" if is_expired else "claimed",
                    task_id=tid,
                    worker_id=worker_id,
                    fencing_token=token,
                    detail={"attempt": raw["attempts"]},
                )
                return LeaseClaim(
                    task_id=tid,
                    worker_id=worker_id,
                    fencing_token=token,
                    lease_expires_at=float(raw["lease_expires_at"]),
                    idempotency_key=str(raw["idempotency_key"]),
                    attempt=int(raw["attempts"]),
                    payload=dict(raw["payload"]),
                )
        return None

    def complete(
        self,
        task_id: str,
        worker_id: str,
        fencing_token: int,
        result: dict[str, Any],
        *,
        idempotency_key: str | None = None,
    ) -> CompleteResult:
        raw = self._tasks.get(task_id)
        if raw is None:
            return CompleteResult("not_found", "unknown task", fencing_token, 0)
        # Naive bug: accepts completion without validating fencing_token, owner, or idempotency.
        idem = idempotency_key if idempotency_key is not None else str(raw["idempotency_key"])
        current_token = int(raw["fencing_token"])
        self._commits.append(
            CommitRecord(
                commit_seq=len(self._commits) + 1,
                task_id=task_id,
                idempotency_key=idem,
                worker_id=worker_id,
                fencing_token=fencing_token,
                payload_hash=hash_payload(result),
                committed_at=self._clock.now(),
            )
        )
        raw["status"] = STATUS_COMPLETED
        raw["result"] = dict(result)
        raw["lease_expires_at"] = None
        self._log(
            event="completed",
            task_id=task_id,
            worker_id=worker_id,
            fencing_token=fencing_token,
            detail={"idempotency_key": idem, "unfenced": True},
        )
        return CompleteResult("accepted", "committed (unfenced)", fencing_token, current_token)

    def fail(
        self,
        task_id: str,
        worker_id: str,
        fencing_token: int,
        error: str,
    ) -> str:
        raw = self._tasks.get(task_id)
        if raw is None:
            return "stale_rejected"
        # Naive bug: never routes to dead-letter queue; requeues forever.
        raw["status"] = STATUS_PENDING
        raw["claimed_by"] = None
        raw["lease_expires_at"] = None
        raw["last_error"] = error
        self._log(
            event="failed",
            task_id=task_id,
            worker_id=worker_id,
            fencing_token=fencing_token,
            detail={"error": error},
        )
        return "requeued"

    def snapshot_tasks(self) -> list[TaskRecord]:
        return [self._to_record(self._tasks[tid]) for tid in self._order]

    def commit_log(self) -> list[CommitRecord]:
        return list(self._commits)

    def audit_log(self) -> list[AuditEntry]:
        return list(self._audit)

    def close(self) -> None:
        return None
