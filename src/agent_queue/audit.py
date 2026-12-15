"""Append-only, hash-chained JSONL audit log.

Every record stores the SHA-256 of the previous record, so editing, deleting or reordering
a record anywhere but the tail breaks the chain from that point on. The chain is
tamper-*evident*, not tamper-proof: truncating the tail cannot be detected unless the head
hash was recorded somewhere else (the demo report prints it for that reason).

A crash in the middle of a write can leave a final record with no newline. The next
``append`` cuts that partial record off and logs a ``torn_tail_dropped`` record with the
number of bytes dropped, so the log keeps working and the loss stays visible.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

GENESIS = "0" * 64


def _canonical(record: dict[str, Any]) -> str:
    return json.dumps(record, sort_keys=True, separators=(",", ":"))


def _digest(prev: str, record: dict[str, Any]) -> str:
    return hashlib.sha256((prev + _canonical(record)).encode()).hexdigest()


@dataclass(frozen=True)
class VerifyResult:
    ok: bool
    records: int
    head: str
    error: str | None = None
    bad_index: int | None = None


class AuditLog:
    """Writer and verifier. ``append`` must be called with the store lock held."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    def _last_line(self) -> str | None:
        if not self.path.exists() or self.path.stat().st_size == 0:
            return None
        size = self.path.stat().st_size
        window = 4096
        with self.path.open("rb") as fh:
            while True:
                start = max(0, size - window)
                fh.seek(start)
                lines = fh.read().splitlines()
                if len(lines) >= 2 or start == 0:
                    return lines[-1].decode() if lines else None
                window *= 2

    def append(
        self,
        ts: float,
        actor: str,
        event: str,
        item_id: str | None,
        data: dict[str, Any],
    ) -> dict[str, Any]:
        dropped = self._drop_torn_tail()
        if dropped:
            self._append(ts, "audit", "torn_tail_dropped", None, {"bytes": dropped})
        return self._append(ts, actor, event, item_id, data)

    def _drop_torn_tail(self) -> int:
        """Cut a final record that has no newline; return how many bytes were cut."""
        if not self.path.exists():
            return 0
        size = self.path.stat().st_size
        if size == 0:
            return 0
        with self.path.open("rb+") as fh:
            fh.seek(size - 1)
            if fh.read(1) == b"\n":
                return 0
            fh.seek(0)
            keep = fh.read().rfind(b"\n") + 1
            fh.truncate(keep)
        return size - keep

    def _append(
        self,
        ts: float,
        actor: str,
        event: str,
        item_id: str | None,
        data: dict[str, Any],
    ) -> dict[str, Any]:
        last = self._last_line()
        if last is None:
            seq, prev = 0, GENESIS
        else:
            previous = json.loads(last)
            seq, prev = previous["seq"] + 1, previous["hash"]
        record: dict[str, Any] = {
            "seq": seq,
            "ts": round(ts, 6),
            "actor": actor,
            "event": event,
            "item_id": item_id,
            "data": data,
            "prev": prev,
        }
        record["hash"] = _digest(prev, record)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(_canonical(record) + "\n")
        return record

    def read(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        return [
            json.loads(line)
            for line in self.path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

    def verify(self) -> VerifyResult:
        return verify_file(self.path)


def verify_file(path: Path) -> VerifyResult:
    """Recompute the chain for ``path`` and report the first broken record, if any."""
    path = Path(path)
    prev = GENESIS
    count = 0
    if not path.exists():
        return VerifyResult(True, 0, prev)
    for index, line in enumerate(path.read_text(encoding="utf-8").splitlines()):
        try:
            record = json.loads(line)
            claimed = record.pop("hash")
        except (ValueError, KeyError):
            return VerifyResult(False, count, prev, "unparseable record", index)
        if record.get("seq") != index:
            return VerifyResult(False, count, prev, "sequence gap or reorder", index)
        if record.get("prev") != prev:
            return VerifyResult(False, count, prev, "previous-hash mismatch", index)
        if _digest(prev, record) != claimed:
            return VerifyResult(False, count, prev, "record hash mismatch", index)
        prev = claimed
        count += 1
    return VerifyResult(True, count, prev)
