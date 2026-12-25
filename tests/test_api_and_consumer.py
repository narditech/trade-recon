import json
from datetime import date

from fastapi.testclient import TestClient

from recon.api import create_app
from recon.consumer import handle_message, handle_record
from recon.service import ReconService
from recon.store import IngestStatus

TRADE = {
    "trade_ref": "T1",
    "isin": "US0378331005",
    "side": "BUY",
    "quantity": "100",
    "price": "189.25",
    "currency": "USD",
    "counterparty": "BROKER-A",
    "trade_date": "2026-11-26",
    "settlement_date": "2026-11-27",
    "executed_at": "2026-11-26T11:30:00-03:00",
}


def client() -> TestClient:
    return TestClient(create_app(ReconService()))


def test_health():
    assert client().get("/health").json() == {"status": "ok"}


def test_end_to_end_recon_flow():
    c = client()
    assert c.post("/trades", json={**TRADE, "source": "INTERNAL"}).status_code == 202
    assert c.post("/trades", json={**TRADE, "source": "EXTERNAL", "price": "190.00"}).status_code == 202
    assert c.post("/trades", json={**TRADE, "source": "INTERNAL", "trade_ref": "T2"}).status_code == 202

    summary = c.post("/recon/2026-11-26").json()["summary"]
    assert summary["PRICE_BREAK"] == 1
    assert summary["MISSING_EXTERNAL"] == 1

    breaks = c.get("/recon/2026-11-26/breaks").json()
    assert {b["status"] for b in breaks} == {"PRICE_BREAK", "MISSING_EXTERNAL"}

    audit = c.get("/audit/verify").json()
    assert audit == {"ok": True, "first_bad_seq": None, "entries": 4}


def test_breaks_before_run_is_404():
    assert client().get("/recon/2026-11-26/breaks").status_code == 404


def test_rejects_float_price_with_422():
    bad = {**TRADE, "source": "INTERNAL", "price": 189.25}
    assert client().post("/trades", json=bad).status_code == 422


def test_consumer_accepts_valid_message():
    svc = ReconService()
    ok, err = handle_message(svc, json.dumps({**TRADE, "source": "EXTERNAL"}).encode())
    assert ok and err is None
    assert len(svc.audit.store.entries()) == 1


def test_consumer_rejects_invalid_message_without_ingesting():
    svc = ReconService()
    ok, err = handle_message(svc, b'{"trade_ref": "X"}')
    assert not ok and "missing" in err.lower()
    assert svc.audit.store.entries() == []


def test_duplicate_ingest_returns_duplicate_status():
    c = client()
    first = c.post("/trades", json={**TRADE, "source": "INTERNAL"})
    second = c.post("/trades", json={**TRADE, "source": "INTERNAL"})
    other_side = c.post("/trades", json={**TRADE, "source": "EXTERNAL"})
    assert first.json()["status"] == IngestStatus.ACCEPTED
    assert second.status_code == 202
    assert second.json()["status"] == IngestStatus.DUPLICATE
    assert other_side.json()["status"] == IngestStatus.ACCEPTED
    summary = c.post("/recon/2026-11-26").json()["summary"]
    assert summary["DUPLICATE"] == 1
    assert summary["MATCHED"] == 1


def test_handle_record_skips_already_consumed_offset():
    svc = ReconService()
    raw = json.dumps({**TRADE, "source": "EXTERNAL"}).encode()
    ok, err = handle_record(svc, raw, topic="trades.external", partition=0, offset=7)
    assert ok and err is None
    ok, err = handle_record(svc, raw, topic="trades.external", partition=0, offset=7)
    assert ok and err is None
    trade_date = date(2026, 11, 26)
    assert len(svc.repo.by_trade_date(trade_date)) == 1
    assert svc.repo.duplicates_by_trade_date(trade_date) == []


def test_new_cluster_reusing_an_offset_does_not_lose_the_trade():
    """A new or recreated Kafka cluster starts again at offset 0. Against a database that
    remembers the old one, its first trades must be stored, not taken for redeliveries."""
    svc = ReconService()
    where = {"topic": "trades.internal", "partition": 0, "offset": 0}
    old = json.dumps({**TRADE, "source": "INTERNAL", "trade_ref": "OLD-CLUSTER"}).encode()
    new = json.dumps({**TRADE, "source": "INTERNAL", "trade_ref": "NEW-CLUSTER"}).encode()
    assert handle_record(svc, old, **where) == (True, None)
    assert handle_record(svc, new, **where) == (True, None)
    stored = {t.trade_ref for t in svc.repo.by_trade_date(date(2026, 11, 26))}
    assert stored == {"OLD-CLUSTER", "NEW-CLUSTER"}
