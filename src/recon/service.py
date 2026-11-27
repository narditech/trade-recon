"""Application service: ingests trades, runs reconciliation, writes the audit trail."""

from __future__ import annotations

from datetime import date
from typing import Protocol

from .audit import AuditLog
from .matching import Tolerances, reconcile, summarize
from .models import ReconResult, Trade


class TradeRepository(Protocol):
    def add(self, trade: Trade) -> None: ...
    def by_trade_date(self, trade_date: date) -> list[Trade]: ...


class InMemoryTradeRepository:
    def __init__(self) -> None:
        self._trades: list[Trade] = []

    def add(self, trade: Trade) -> None:
        self._trades.append(trade)

    def by_trade_date(self, trade_date: date) -> list[Trade]:
        return [t for t in self._trades if t.trade_date == trade_date]


class ReconService:
    def __init__(
        self,
        repo: TradeRepository | None = None,
        audit: AuditLog | None = None,
        tolerances: Tolerances | None = None,
    ) -> None:
        self.repo = repo or InMemoryTradeRepository()
        self.audit = audit or AuditLog()
        self.tolerances = tolerances or Tolerances()
        self.last_results: dict[date, list[ReconResult]] = {}

    def ingest(self, trade: Trade) -> None:
        self.repo.add(trade)
        self.audit.record(
            "trade.ingested",
            {"source": trade.source.value, "trade_ref": trade.trade_ref, "isin": trade.isin},
        )

    def run(self, trade_date: date) -> list[ReconResult]:
        results = reconcile(self.repo.by_trade_date(trade_date), self.tolerances)
        self.last_results[trade_date] = results
        self.audit.record(
            "recon.completed",
            {"trade_date": trade_date.isoformat(), "summary": summarize(results)},
        )
        return results
