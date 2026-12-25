import os
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest

from recon.consumer import handle_record
from recon.models import BreakType, Source
from recon.service import ReconService, service_from_env
from recon.sql_store import SqlTradeRepository, is_unique_violation, parse_database_url
from recon.store import IngestStatus, InMemoryTradeRepository, KafkaOffset, OffsetAlreadyConsumed

TRADE_DATE = date(2026, 11, 26)
POSTGRES_URL = os.getenv("TRADE_RECON_POSTGRES_URL", "postgresql://recon:recon@127.0.0.1:5432/recon")
ROOT = Path(__file__).resolve().parents[1]
SHA = "ab" * 32


def _sqlite_url(tmp_path: Path) -> str:
    return f"sqlite:///{tmp_path / 'recon.db'}"


def _open_sql(url: str) -> tuple[ReconService, SqlTradeRepository]:
    repo = SqlTradeRepository.from_url(url)
    return ReconService(repo=repo), repo


def _postgres_available() -> bool:
    try:
        repo = SqlTradeRepository.from_url(POSTGRES_URL)
    except Exception:
        return False
    repo.close()
    return True


requires_postgres = pytest.mark.skipif(not _postgres_available(), reason="PostgreSQL is not reachable")


def test_in_memory_duplicate_is_classified_on_ingest(make_trade):
    repo = InMemoryTradeRepository()
    trade = make_trade()
    assert repo.add(trade) is IngestStatus.ACCEPTED
    assert repo.add(trade) is IngestStatus.DUPLICATE
    assert repo.by_trade_date(TRADE_DATE) == [trade]
    assert repo.duplicates_by_trade_date(TRADE_DATE) == [trade]


def test_same_trade_ref_from_the_other_source_is_not_a_duplicate(make_trade):
    svc = ReconService()
    assert svc.ingest(make_trade()) is IngestStatus.ACCEPTED
    assert svc.ingest(make_trade(source=Source.EXTERNAL)) is IngestStatus.ACCEPTED
    results = svc.run(TRADE_DATE)
    assert [r.status for r in results] == [BreakType.MATCHED]


def test_parse_database_url_sqlite_and_postgres():
    assert parse_database_url("sqlite:///:memory:") == ("sqlite", ":memory:")
    assert parse_database_url("sqlite:///./recon.db") == ("sqlite", "./recon.db")
    dialect, target = parse_database_url("postgresql://recon:recon@localhost:5432/recon")
    assert dialect == "postgresql"
    assert target.startswith("postgresql://")
    dialect, target = parse_database_url("postgres://recon:recon@localhost:5432/recon")
    assert dialect == "postgresql"
    assert target.startswith("postgresql://")
    with pytest.raises(ValueError, match="unsupported"):
        parse_database_url("mysql://localhost/recon")


def test_unique_violation_detects_sqlite_and_sqlstate():
    assert is_unique_violation(sqlite3.IntegrityError("UNIQUE constraint failed: trades.source, trades.trade_ref"))
    assert is_unique_violation(sqlite3.IntegrityError("CHECK constraint failed: side")) is False
    assert is_unique_violation(Exception("UNIQUE constraint failed: trades.source, trades.trade_ref")) is False

    class PgError(Exception):
        sqlstate = "23505"

    assert is_unique_violation(PgError())
    wrapped = Exception("insert failed")
    wrapped.__cause__ = PgError()
    assert is_unique_violation(wrapped)


def test_migrations_enforce_source_trade_ref_and_offset_uniqueness():
    postgres = (ROOT / "migrations" / "001_schema.sql").read_text()
    sqlite = (ROOT / "sql" / "sqlite_schema.sql").read_text()
    for ddl in (postgres, sqlite):
        assert "UNIQUE (source, trade_ref)" in ddl
        assert 'UNIQUE (topic, partition, "offset", payload_sha256)' in ddl


def test_sqlite_duplicate_survives_process_restart(tmp_path, make_trade):
    url = _sqlite_url(tmp_path)
    svc, repo = _open_sql(url)
    assert svc.ingest(make_trade()) is IngestStatus.ACCEPTED
    repo.close()
    del svc, repo

    restarted, repo2 = _open_sql(url)
    assert restarted.ingest(make_trade()) is IngestStatus.DUPLICATE
    results = restarted.run(TRADE_DATE)
    statuses = sorted(r.status for r in results)
    assert statuses == [BreakType.DUPLICATE, BreakType.MISSING_EXTERNAL]
    assert sum(1 for r in results if r.status is BreakType.MATCHED) == 0
    repo2.close()


def _assert_conflict_visible(svc: ReconService, incoming_price: str, incoming_qty: str) -> None:
    duplicate_events = [e for e in svc.audit.store.entries() if e.event == "trade.duplicate"]
    assert duplicate_events, "conflicting redelivery must be written to the audit log"
    payload = duplicate_events[-1].payload
    discrepancies = payload["discrepancies"]
    assert discrepancies["price"].startswith("stored=189.25")
    assert f"incoming={incoming_price}" in discrepancies["price"]
    assert discrepancies["quantity"].startswith("stored=100")
    assert f"incoming={incoming_qty}" in discrepancies["quantity"]
    assert payload["stored"]["price"].startswith("189.25")
    assert payload["incoming"]["price"].startswith(incoming_price)
    assert payload["stored"]["quantity"].startswith("100")
    assert payload["incoming"]["quantity"].startswith(incoming_qty)

    results = svc.run(TRADE_DATE)
    duplicate = next(r for r in results if r.status is BreakType.DUPLICATE)
    assert duplicate.details["price"].startswith("stored=189.25")
    assert f"incoming={incoming_price}" in duplicate.details["price"]
    assert duplicate.details["quantity"].startswith("stored=100")
    assert f"incoming={incoming_qty}" in duplicate.details["quantity"]
    assert any(r.status is BreakType.MISSING_EXTERNAL for r in results)
    assert all(r.status is not BreakType.MATCHED for r in results)


def test_sqlite_conflicting_redelivery_is_recorded_after_restart(tmp_path, make_trade):
    url = _sqlite_url(tmp_path)
    svc, repo = _open_sql(url)
    original = make_trade()
    assert svc.ingest(original) is IngestStatus.ACCEPTED
    repo.close()
    del svc, repo

    restarted, repo2 = _open_sql(url)
    conflict = make_trade(price=Decimal("190.00"), quantity=Decimal("90"))
    assert restarted.ingest(conflict) is IngestStatus.DUPLICATE
    stored = repo2.get(original.source, original.trade_ref)
    assert stored is not None
    assert stored.price == original.price
    assert stored.quantity == original.quantity
    extras = repo2.duplicates_by_trade_date(TRADE_DATE)
    assert len(extras) == 1
    assert extras[0].price == Decimal("190.00")
    assert extras[0].quantity == Decimal("90")
    _assert_conflict_visible(restarted, "190", "90")
    repo2.close()


def test_api_conflicting_duplicate_returns_details():
    from fastapi.testclient import TestClient

    from recon.api import create_app

    client = TestClient(create_app(ReconService()))
    body = {
        "source": "INTERNAL",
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
    assert client.post("/trades", json=body).json()["status"] == "ACCEPTED"
    conflict = client.post("/trades", json={**body, "price": "191.10", "quantity": "80"})
    assert conflict.status_code == 202
    payload = conflict.json()
    assert payload["status"] == "DUPLICATE"
    assert payload["details"]["price"] == "stored=189.25 incoming=191.1"
    assert payload["details"]["quantity"] == "stored=100 incoming=80"


def test_sqlite_other_source_still_matches_after_restart(tmp_path, make_trade):
    url = _sqlite_url(tmp_path)
    svc, repo = _open_sql(url)
    assert svc.ingest(make_trade()) is IngestStatus.ACCEPTED
    repo.close()

    restarted, repo2 = _open_sql(url)
    assert restarted.ingest(make_trade(source=Source.EXTERNAL)) is IngestStatus.ACCEPTED
    results = restarted.run(TRADE_DATE)
    assert [r.status for r in results] == [BreakType.MATCHED]
    repo2.close()


def test_sqlite_concurrent_inserts_yield_one_accept(tmp_path, make_trade):
    url = _sqlite_url(tmp_path)
    seed, seed_repo = _open_sql(url)
    seed_repo.close()
    del seed

    trade = make_trade()
    outcomes: list[IngestStatus] = []
    barrier = threading.Barrier(8)

    def worker() -> None:
        repo = SqlTradeRepository.from_url(url)
        barrier.wait()
        outcomes.append(repo.add(trade))
        repo.close()

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert outcomes.count(IngestStatus.ACCEPTED) == 1
    assert outcomes.count(IngestStatus.DUPLICATE) == 7


def test_sqlite_offset_is_idempotent_across_restart(tmp_path, make_trade):
    url = _sqlite_url(tmp_path)
    at = KafkaOffset("trades.internal", 0, 42, SHA)
    repo = SqlTradeRepository.from_url(url)
    assert repo.add(make_trade(), at) is IngestStatus.ACCEPTED
    repo.close()

    repo2 = SqlTradeRepository.from_url(url)
    assert repo2.already_consumed(at) is True
    with pytest.raises(OffsetAlreadyConsumed):
        repo2.add(make_trade(), at)
    assert repo2.duplicates_by_trade_date(make_trade().trade_date) == []
    repo2.close()


def test_sqlite_threads_sharing_one_repository_lose_nothing(tmp_path, make_trade):
    """The API's worker threads share one connection. A duplicate in one thread
    must not roll back a trade another thread was told is ACCEPTED."""
    url = _sqlite_url(tmp_path)
    repo = SqlTradeRepository.from_url(url)
    repo.add(make_trade(trade_ref="DUP"))
    refs = ["DUP" if i % 2 else f"N-{i}" for i in range(200)]
    with ThreadPoolExecutor(16) as pool:
        statuses = list(pool.map(lambda ref: repo.add(make_trade(trade_ref=ref)), refs))
    repo.close()

    accepted = {ref for ref, status in zip(refs, statuses, strict=True) if status is IngestStatus.ACCEPTED}
    assert accepted == {ref for ref in refs if ref != "DUP"}
    reopened = SqlTradeRepository.from_url(url)
    day = make_trade().trade_date
    assert {t.trade_ref for t in reopened.by_trade_date(day)} == accepted | {"DUP"}
    assert len(reopened.duplicates_by_trade_date(day)) == 100
    reopened.close()


def test_sqlite_trade_and_offset_are_stored_together(tmp_path, make_trade, monkeypatch):
    """A failure after the offset insert leaves neither row behind."""
    repo = SqlTradeRepository.from_url(_sqlite_url(tmp_path))
    at = KafkaOffset("trades.internal", 0, 7, SHA)
    insert = repo._insert_unique

    def crash_on_trade(sql, params):
        if "INTO trades" in sql:
            raise RuntimeError("process died")
        return insert(sql, params)

    monkeypatch.setattr(repo, "_insert_unique", crash_on_trade)
    with pytest.raises(RuntimeError):
        repo.add(make_trade(), at)
    monkeypatch.undo()
    assert repo.already_consumed(at) is False
    assert repo.add(make_trade(), at) is IngestStatus.ACCEPTED
    repo.close()


def test_consumer_ignores_a_record_stored_between_check_and_insert(make_trade, monkeypatch):
    service = ReconService()
    raw = make_trade().model_dump_json().encode()
    where = {"topic": "trades.internal", "partition": 0, "offset": 1}
    assert handle_record(service, raw, **where) == (True, None)
    monkeypatch.setattr(service.repo, "already_consumed", lambda *_: False)
    assert handle_record(service, raw, **where) == (True, None)
    assert service.repo.duplicates_by_trade_date(make_trade().trade_date) == []


def test_service_from_env_uses_sqlite_when_database_url_set(tmp_path, monkeypatch, make_trade):
    url = _sqlite_url(tmp_path)
    monkeypatch.setenv("DATABASE_URL", url)
    svc = service_from_env()
    assert isinstance(svc.repo, SqlTradeRepository)
    assert svc.ingest(make_trade()) is IngestStatus.ACCEPTED
    svc.repo.close()

    restarted = service_from_env()
    assert restarted.ingest(make_trade()) is IngestStatus.DUPLICATE
    restarted.repo.close()


def test_service_from_env_defaults_to_memory(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    svc = service_from_env()
    assert isinstance(svc.repo, InMemoryTradeRepository)


def test_in_memory_get_and_repeat_offset(make_trade):
    repo = InMemoryTradeRepository()
    trade = make_trade()
    assert repo.get(trade.source, trade.trade_ref) is None
    repo.add(trade)
    assert repo.get(trade.source, trade.trade_ref) == trade
    at = KafkaOffset("trades.internal", 0, 1, SHA)
    repo.add(make_trade(trade_ref="T-2"), at)
    with pytest.raises(OffsetAlreadyConsumed):
        repo.add(make_trade(trade_ref="T-3"), at)


def test_sqlite_memory_url_round_trip(make_trade):
    repo = SqlTradeRepository.from_url("sqlite:///:memory:")
    trade = make_trade()
    assert repo.add(trade) is IngestStatus.ACCEPTED
    loaded = repo.get(trade.source, trade.trade_ref)
    assert loaded is not None
    assert loaded.price == trade.price
    repo.close()


def test_sqlite_check_constraint_is_not_classified_as_duplicate(tmp_path, make_trade):
    repo = SqlTradeRepository.from_url(_sqlite_url(tmp_path))
    trade = make_trade()
    with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
        repo._execute(
            "INSERT INTO trades (source, trade_ref, isin, side, quantity, price, currency, "
            "counterparty, trade_date, settlement_date, executed_at) VALUES "
            "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "INTERNAL",
                "BAD",
                trade.isin,
                "HOLD",
                str(trade.quantity),
                str(trade.price),
                trade.currency,
                trade.counterparty,
                trade.trade_date.isoformat(),
                trade.settlement_date.isoformat(),
                trade.executed_at.isoformat(),
            ),
        )
    repo.close()


def _truncate_postgres(repo: SqlTradeRepository) -> None:
    repo._execute("TRUNCATE trade_duplicates, trades, consumed_offsets RESTART IDENTITY")


@requires_postgres
def test_postgres_duplicate_survives_process_restart(make_trade):
    ref = f"PG-{uuid4().hex[:12]}"
    svc, repo = _open_sql(POSTGRES_URL)
    _truncate_postgres(repo)
    trade = make_trade(ref=ref)
    assert svc.ingest(trade) is IngestStatus.ACCEPTED
    repo.close()

    restarted, repo2 = _open_sql(POSTGRES_URL)
    assert restarted.ingest(trade) is IngestStatus.DUPLICATE
    results = restarted.run(TRADE_DATE)
    statuses = sorted(r.status for r in results)
    assert statuses == [BreakType.DUPLICATE, BreakType.MISSING_EXTERNAL]
    repo2.close()


@requires_postgres
def test_postgres_conflicting_redelivery_is_recorded_after_restart(make_trade):
    ref = f"PG-{uuid4().hex[:12]}"
    svc, repo = _open_sql(POSTGRES_URL)
    _truncate_postgres(repo)
    original = make_trade(ref=ref)
    assert svc.ingest(original) is IngestStatus.ACCEPTED
    repo.close()

    restarted, repo2 = _open_sql(POSTGRES_URL)
    conflict = make_trade(ref=ref, price=Decimal("190.00"), quantity=Decimal("90"))
    assert restarted.ingest(conflict) is IngestStatus.DUPLICATE
    stored = repo2.get(original.source, original.trade_ref)
    assert stored is not None
    assert stored.price == original.price
    _assert_conflict_visible(restarted, "190", "90")
    repo2.close()


@requires_postgres
def test_postgres_same_ref_from_other_source_matches(make_trade):
    ref = f"PG-{uuid4().hex[:12]}"
    svc, repo = _open_sql(POSTGRES_URL)
    _truncate_postgres(repo)
    assert svc.ingest(make_trade(ref=ref)) is IngestStatus.ACCEPTED
    repo.close()

    restarted, repo2 = _open_sql(POSTGRES_URL)
    assert restarted.ingest(make_trade(source=Source.EXTERNAL, ref=ref)) is IngestStatus.ACCEPTED
    results = restarted.run(TRADE_DATE)
    assert [r.status for r in results] == [BreakType.MATCHED]
    repo2.close()


@requires_postgres
def test_postgres_concurrent_unique_constraint(make_trade):
    ref = f"PG-{uuid4().hex[:12]}"
    seed, seed_repo = _open_sql(POSTGRES_URL)
    _truncate_postgres(seed_repo)
    seed_repo.close()
    del seed
    trade = make_trade(ref=ref)
    outcomes: list[IngestStatus] = []
    barrier = threading.Barrier(8)

    def worker() -> None:
        repo = SqlTradeRepository.from_url(POSTGRES_URL)
        barrier.wait()
        outcomes.append(repo.add(trade))
        repo.close()

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert outcomes.count(IngestStatus.ACCEPTED) == 1
    assert outcomes.count(IngestStatus.DUPLICATE) == 7


@requires_postgres
def test_postgres_offset_is_stored_with_the_trade(make_trade):
    at = KafkaOffset("trades.internal", 1, uuid4().int % 1_000_000_000, SHA)
    repo = SqlTradeRepository.from_url(POSTGRES_URL)
    _truncate_postgres(repo)
    assert repo.add(make_trade(), at) is IngestStatus.ACCEPTED
    repo.close()
    repo2 = SqlTradeRepository.from_url(POSTGRES_URL)
    assert repo2.already_consumed(at) is True
    with pytest.raises(OffsetAlreadyConsumed):
        repo2.add(make_trade(), at)
    repo2.close()


@requires_postgres
def test_postgres_database_from_before_the_constraint_gets_it(make_trade):
    """IF NOT EXISTS keeps an old trades table as it is, so the adapter must add UNIQUE."""
    repo = SqlTradeRepository.from_url(POSTGRES_URL)
    _truncate_postgres(repo)
    repo._execute("ALTER TABLE trades DROP CONSTRAINT IF EXISTS trades_source_trade_ref_key")
    repo.close()

    upgraded = SqlTradeRepository.from_url(POSTGRES_URL)
    assert upgraded.add(make_trade()) is IngestStatus.ACCEPTED
    assert upgraded.add(make_trade()) is IngestStatus.DUPLICATE
    upgraded.close()


def _record(make_trade, ref: str) -> bytes:
    return make_trade(ref=ref).model_dump_json().encode()


def _downgrade_offsets(repo: SqlTradeRepository) -> None:
    """Put back the table as it was before it knew which record an offset held."""
    repo._execute("DROP TABLE consumed_offsets")
    repo._execute(
        'CREATE TABLE consumed_offsets (topic TEXT NOT NULL, partition INTEGER NOT NULL, "offset" BIGINT NOT NULL, '
        'consumed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, UNIQUE (topic, partition, "offset"))'
    )
    repo._execute("INSERT INTO consumed_offsets (topic, partition, \"offset\") VALUES ('trades.internal', 0, 0)")
    if repo.dialect == "sqlite":
        repo._conn.commit()


def _check_new_cluster(url: str, make_trade) -> None:
    where = {"topic": "trades.internal", "partition": 0, "offset": 0}
    svc, repo = _open_sql(url)
    assert handle_record(svc, _record(make_trade, "OLD"), **where) == (True, None)
    repo.close()

    # Same database, new cluster: offset 0 is now another record.
    svc, repo = _open_sql(url)
    assert handle_record(svc, _record(make_trade, "NEW"), **where) == (True, None)
    # Redeliveries on either cluster are still ignored.
    assert handle_record(svc, _record(make_trade, "NEW"), **where) == (True, None)
    assert handle_record(svc, _record(make_trade, "OLD"), **where) == (True, None)
    assert {t.trade_ref for t in repo.by_trade_date(TRADE_DATE)} == {"OLD", "NEW"}
    assert repo.duplicates_by_trade_date(TRADE_DATE) == []
    repo.close()


def _check_upgrade(url: str, make_trade) -> None:
    where = {"topic": "trades.internal", "partition": 0, "offset": 0}
    svc, repo = _open_sql(url)
    repo.add(make_trade(ref="OLD"))
    _downgrade_offsets(repo)
    repo.close()

    upgraded, repo = _open_sql(url)
    kept = repo._query('SELECT topic, partition, "offset" FROM consumed_offsets', ())
    assert [tuple(dict(row).values()) for row in kept] == [("trades.internal", 0, 0)]
    # The old row does not say which record it was, so it cannot hide this one.
    assert handle_record(upgraded, _record(make_trade, "NEW"), **where) == (True, None)
    # A redelivery from before the upgrade is reported instead of ignored. It is never lost.
    assert handle_record(upgraded, _record(make_trade, "OLD"), **where) == (True, None)
    assert {t.trade_ref for t in repo.by_trade_date(TRADE_DATE)} == {"OLD", "NEW"}
    assert [t.trade_ref for t in repo.duplicates_by_trade_date(TRADE_DATE)] == ["OLD"]
    repo.close()

    # Opening it again must not run the upgrade twice.
    again, repo = _open_sql(url)
    assert handle_record(again, _record(make_trade, "NEW"), **where) == (True, None)
    assert len(repo.duplicates_by_trade_date(TRADE_DATE)) == 1
    repo.close()


def test_sqlite_new_cluster_reusing_an_offset_does_not_lose_the_trade(tmp_path, make_trade):
    _check_new_cluster(_sqlite_url(tmp_path), make_trade)


def test_sqlite_offsets_table_without_the_record_hash_is_upgraded(tmp_path, make_trade):
    _check_upgrade(_sqlite_url(tmp_path), make_trade)


@requires_postgres
def test_postgres_new_cluster_reusing_an_offset_does_not_lose_the_trade(make_trade):
    _, repo = _open_sql(POSTGRES_URL)
    _truncate_postgres(repo)
    repo.close()
    _check_new_cluster(POSTGRES_URL, make_trade)


@requires_postgres
def test_postgres_offsets_table_without_the_record_hash_is_upgraded(make_trade):
    _, repo = _open_sql(POSTGRES_URL)
    _truncate_postgres(repo)
    repo.close()
    _check_upgrade(POSTGRES_URL, make_trade)
