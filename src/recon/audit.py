"""Tamper-evident, append-only audit log.

Each entry stores the SHA-256 of (previous hash + canonical JSON payload).
Editing or deleting any past entry breaks the chain, which ``verify`` detects.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Protocol

GENESIS = "0" * 64


def _canonical(payload: dict[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)


def chain_hash(prev_hash: str, payload: dict[str, Any]) -> str:
    return hashlib.sha256((prev_hash + _canonical(payload)).encode()).hexdigest()


@dataclass(frozen=True)
class AuditEntry:
    seq: int
    event: str
    payload: dict[str, Any]
    recorded_at: datetime
    prev_hash: str
    hash: str


class AuditStore(Protocol):
    def append(self, entry: AuditEntry) -> None: ...
    def entries(self) -> list[AuditEntry]: ...


@dataclass
class InMemoryAuditStore:
    _entries: list[AuditEntry] = field(default_factory=list)

    def append(self, entry: AuditEntry) -> None:
        self._entries.append(entry)

    def entries(self) -> list[AuditEntry]:
        return list(self._entries)


class AuditLog:
    def __init__(self, store: AuditStore | None = None) -> None:
        self.store = store or InMemoryAuditStore()

    def record(self, event: str, payload: dict[str, Any]) -> AuditEntry:
        existing = self.store.entries()
        prev = existing[-1].hash if existing else GENESIS
        body = {"event": event, "payload": payload}
        entry = AuditEntry(
            seq=len(existing) + 1,
            event=event,
            payload=payload,
            recorded_at=datetime.now(UTC),
            prev_hash=prev,
            hash=chain_hash(prev, body),
        )
        self.store.append(entry)
        return entry

    def verify(self) -> tuple[bool, int | None]:
        """Return (ok, first_bad_seq)."""
        prev = GENESIS
        for e in self.store.entries():
            expected = chain_hash(prev, {"event": e.event, "payload": e.payload})
            if e.prev_hash != prev or e.hash != expected:
                return False, e.seq
            prev = e.hash
        return True, None
