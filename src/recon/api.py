"""HTTP API (FastAPI)."""

from __future__ import annotations

from datetime import date

from fastapi import FastAPI, HTTPException

from .matching import summarize
from .models import ReconResult, Trade
from .service import ReconService, service_from_env
from .store import IngestStatus, duplicate_details


def create_app(service: ReconService | None = None) -> FastAPI:
    svc = service or service_from_env()
    app = FastAPI(title="trade-recon", version="0.1.0")
    app.state.service = svc

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/trades", status_code=202)
    def ingest(trade: Trade) -> dict[str, object]:
        status = svc.ingest(trade)
        body: dict[str, object] = {"accepted": trade.trade_ref, "status": status.value}
        if status is IngestStatus.DUPLICATE:
            stored = svc.repo.get(trade.source, trade.trade_ref)
            body["details"] = duplicate_details(trade, stored)
        return body

    @app.post("/recon/{trade_date}")
    def run(trade_date: date) -> dict[str, object]:
        results = svc.run(trade_date)
        return {"trade_date": trade_date.isoformat(), "summary": summarize(results)}

    @app.get("/recon/{trade_date}/breaks", response_model=list[ReconResult])
    def breaks(trade_date: date) -> list[ReconResult]:
        if trade_date not in svc.last_results:
            raise HTTPException(status_code=404, detail="reconciliation not run for this date")
        return [r for r in svc.last_results[trade_date] if r.is_break]

    @app.get("/audit/verify")
    def verify() -> dict[str, object]:
        ok, bad = svc.audit.verify()
        return {"ok": ok, "first_bad_seq": bad, "entries": len(svc.audit.store.entries())}

    return app


app = create_app()
