"""Application service: ingests trades, runs reconciliation, writes the audit trail."""

from __future__ import annotations

import os
from datetime import date

from .audit import AuditLog
from .matching import Tolerances, reconcile, summarize
from .models import ReconResult, Trade
from .store import (
    IngestStatus,
    InMemoryTradeRepository,
    KafkaOffset,
    TradeRepository,
    duplicate_details,
    duplicate_result,
    trade_snapshot,
)

# Re-exported so adapters can keep importing the port from the service module.
__all__ = [
    "InMemoryTradeRepository",
    "IngestStatus",
    "ReconService",
    "TradeRepository",
    "service_from_env",
]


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

    def ingest(self, trade: Trade, offset: KafkaOffset | None = None) -> IngestStatus:
        status = self.repo.add(trade, offset)
        payload: dict[str, object] = {
            "source": trade.source.value,
            "trade_ref": trade.trade_ref,
            "isin": trade.isin,
        }
        if status is IngestStatus.DUPLICATE:
            stored = self.repo.get(trade.source, trade.trade_ref)
            payload["incoming"] = trade_snapshot(trade)
            payload["discrepancies"] = duplicate_details(trade, stored)
            if stored is not None:
                payload["stored"] = trade_snapshot(stored)
            self.audit.record("trade.duplicate", payload)
            return status
        self.audit.record("trade.ingested", payload)
        return status

    def run(self, trade_date: date) -> list[ReconResult]:
        results = reconcile(self.repo.by_trade_date(trade_date), self.tolerances)
        for trade in self.repo.duplicates_by_trade_date(trade_date):
            stored = self.repo.get(trade.source, trade.trade_ref)
            results.append(duplicate_result(trade, stored))
        self.last_results[trade_date] = results
        self.audit.record(
            "recon.completed",
            {"trade_date": trade_date.isoformat(), "summary": summarize(results)},
        )
        return results


def service_from_env() -> ReconService:
    """In-memory by default. ``DATABASE_URL`` selects the SQL adapter."""
    url = os.getenv("DATABASE_URL", "").strip()
    if not url:
        return ReconService()
    from .sql_store import SqlTradeRepository

    return ReconService(repo=SqlTradeRepository.from_url(url))
