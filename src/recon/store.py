"""Persistence port for ingested trades, duplicates and Kafka offsets.

The matching engine stays free of storage: it still receives an iterable of
``Trade`` objects. Dedup lives here so a SQL ``UNIQUE`` constraint can survive
a process restart, while the in-memory adapter remains the default for tests.
"""

from __future__ import annotations

import threading
from datetime import date
from enum import StrEnum
from typing import NamedTuple, Protocol

from .matching import field_discrepancies
from .models import BreakType, ReconResult, Source, Trade


class IngestStatus(StrEnum):
    ACCEPTED = "ACCEPTED"
    DUPLICATE = "DUPLICATE"


class KafkaOffset(NamedTuple):
    """Which Kafka record a trade came from. Stored in the same transaction as the trade.

    A position alone does not identify a record: a new cluster, or a recreated
    topic, counts from zero again. The hash of the record's bytes tells a
    redelivery from a different record that landed on the same position.
    """

    topic: str
    partition: int
    offset: int
    payload_sha256: str


class OffsetAlreadyConsumed(Exception):
    """This same record was stored before, so nothing was written."""


class TradeRepository(Protocol):
    def add(self, trade: Trade, offset: KafkaOffset | None = None) -> IngestStatus: ...
    def get(self, source: Source, trade_ref: str) -> Trade | None: ...
    def by_trade_date(self, trade_date: date) -> list[Trade]: ...
    def duplicates_by_trade_date(self, trade_date: date) -> list[Trade]: ...
    def already_consumed(self, at: KafkaOffset) -> bool: ...


def trade_snapshot(trade: Trade) -> dict[str, str]:
    return {
        "source": trade.source.value,
        "trade_ref": trade.trade_ref,
        "isin": trade.isin,
        "side": trade.side.value,
        "quantity": format(trade.quantity, "f"),
        "price": format(trade.price, "f"),
        "currency": trade.currency,
        "counterparty": trade.counterparty,
        "trade_date": trade.trade_date.isoformat(),
        "settlement_date": trade.settlement_date.isoformat(),
        "executed_at": trade.executed_at.isoformat(),
    }


def duplicate_details(incoming: Trade, stored: Trade | None) -> dict[str, str]:
    details = {"source": incoming.source.value}
    if stored is None:
        details["stored"] = "missing"
        return details
    details.update(field_discrepancies(stored, incoming))
    return details


def duplicate_result(trade: Trade, stored: Trade | None = None) -> ReconResult:
    """Build the same ``DUPLICATE`` result the matcher emits for a repeated reference."""
    return ReconResult(
        status=BreakType.DUPLICATE,
        internal_ref=trade.trade_ref if trade.source is Source.INTERNAL else None,
        external_ref=trade.trade_ref if trade.source is Source.EXTERNAL else None,
        isin=trade.isin,
        details=duplicate_details(trade, stored),
    )


class InMemoryTradeRepository:
    """Fast default store. Uniqueness is ``(source, trade_ref)``, same as the SQL adapter."""

    def __init__(self) -> None:
        self._trades: list[Trade] = []
        self._keys: set[tuple[Source, str]] = set()
        self._duplicates: list[Trade] = []
        self._offsets: set[KafkaOffset] = set()
        self._lock = threading.Lock()

    def add(self, trade: Trade, offset: KafkaOffset | None = None) -> IngestStatus:
        with self._lock:
            if offset is not None:
                if offset in self._offsets:
                    raise OffsetAlreadyConsumed(offset)
                self._offsets.add(offset)
            return self._store(trade)

    def _store(self, trade: Trade) -> IngestStatus:
        key = (trade.source, trade.trade_ref)
        if key in self._keys:
            self._duplicates.append(trade)
            return IngestStatus.DUPLICATE
        self._keys.add(key)
        self._trades.append(trade)
        return IngestStatus.ACCEPTED

    def get(self, source: Source, trade_ref: str) -> Trade | None:
        for trade in self._trades:
            if trade.source is source and trade.trade_ref == trade_ref:
                return trade
        return None

    def by_trade_date(self, trade_date: date) -> list[Trade]:
        return [t for t in self._trades if t.trade_date == trade_date]

    def duplicates_by_trade_date(self, trade_date: date) -> list[Trade]:
        visible: list[Trade] = []
        for trade in self._duplicates:
            stored = self.get(trade.source, trade.trade_ref)
            stored_date = stored.trade_date if stored is not None else None
            if trade.trade_date == trade_date or stored_date == trade_date:
                visible.append(trade)
        return visible

    def already_consumed(self, at: KafkaOffset) -> bool:
        return at in self._offsets
