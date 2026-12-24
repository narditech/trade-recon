"""Tamper-evident, append-only audit log.

Each entry stores the SHA-256 of (previous hash + canonical JSON of its sequence
number, timestamp, event and payload). Editing any field of a past entry, or
deleting one from the middle, breaks the chain, which ``verify`` detects.

Dropping the newest entries leaves a shorter chain that is still valid: catching
that needs the latest hash stored somewhere the log's writer cannot change.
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


def _body(seq: int, recorded_at: datetime, event: str, payload: dict[str, Any]) -> dict[str, Any]:
    # Normalise to UTC so the hash survives a TIMESTAMPTZ round trip.
    return {"seq": seq, "recorded_at": recorded_at.astimezone(UTC).isoformat(), "event": event, "payload": payload}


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
        seq = len(existing) + 1
        recorded_at = datetime.now(UTC)
        entry = AuditEntry(
            seq=seq,
            event=event,
            payload=payload,
            recorded_at=recorded_at,
            prev_hash=prev,
            hash=chain_hash(prev, _body(seq, recorded_at, event, payload)),
        )
        self.store.append(entry)
        return entry

    def verify(self) -> tuple[bool, int | None]:
        """Return (ok, first_bad_seq)."""
        prev = GENESIS
        for e in self.store.entries():
            expected = chain_hash(prev, _body(e.seq, e.recorded_at, e.event, e.payload))
            if e.prev_hash != prev or e.hash != expected:
                return False, e.seq
            prev = e.hash
        return True, None
