# trade-recon

Reconciles **internal trade bookings** against **broker/custodian confirmations**, flags every break, and keeps a **tamper-evident audit trail** of what happened.

This is the kind of daily control that capital-markets operations teams run before settlement: "does what we booked match what the street says we did?"

> **Article series:** A [5-part technical series](https://narditech.com/articles/#trade-recon) on narditech.com walks through this project. Start with [Part 1: what a trade reconciliation actually has to catch](https://narditech.com/articles/trade-recon-1-the-business-problem/).

```
 trades.internal ─┐                      ┌─► POST /recon/{date} ─► summary
                  ├─► consumer ─► store ─┤
 trades.external ─┘     │                └─► GET  /recon/{date}/breaks
                        └─► trades.dlq (invalid messages)
                                            GET  /audit/verify  (hash chain check)
```

The matching engine stays independent of storage. By default each process uses an in-memory store. Set `DATABASE_URL` to persist trades in SQLite or PostgreSQL; see [Persistence and restart-safe duplicates](#persistence-and-restart-safe-duplicates).

## What it does

**Matching engine** (`src/recon/matching.py`)

1. *Reference pass*: both sides carry the same `trade_ref`. The reference only pairs them: instrument, side, counterparty, trade date and currency still have to agree.
2. *Economic pass*: references differ, so pair on `(ISIN, side, counterparty, trade date, currency)` and pick the closest quantity, then the closest price.

Every input trade ends up in exactly one result:

| Status | Meaning |
|---|---|
| `MATCHED` | quantity equal, price within tolerance (default 0.5 bp), same settlement date |
| `TERMS_BREAK` | same reference, but instrument, side, counterparty, trade date or currency differ |
| `PRICE_BREAK` | price differs beyond tolerance (difference reported in bps) |
| `QUANTITY_BREAK` | quantities differ |
| `SETTLEMENT_DATE_BREAK` | economics agree, settlement dates do not |
| `MISSING_EXTERNAL` | we booked it, the broker never confirmed |
| `MISSING_INTERNAL` | the broker confirmed it, we never booked it |
| `DUPLICATE` | same reference received twice from the same side |

**Precision rules** (`src/recon/models.py`)
- Prices and quantities are `Decimal` end to end. JSON floats are **rejected** (`189.25` → 422, `"189.25"` → OK).
- Timestamps must be timezone-aware and are normalized to UTC.
- ISINs are validated; settlement can't precede the trade date.

**Audit trail** (`src/recon/audit.py`)
- Append-only, each entry hashes `previous hash + canonical JSON` of its sequence number, timestamp, event and payload.
- Editing any field of a past entry, or deleting one from the middle, breaks the chain; `GET /audit/verify` returns the first bad sequence number. Dropping the newest entries is not detectable from the log alone: that needs the latest hash anchored elsewhere.
- In Postgres, a trigger blocks `UPDATE`/`DELETE` on `audit_log` (`migrations/001_schema.sql`). The Python audit store is still in memory.

**Ingestion** (`src/recon/consumer.py`)
- `aiokafka` consumer with manual commits (at-least-once). A redelivered trade is classified `DUPLICATE`.
- Invalid payloads go to `trades.dlq` with the validation error, so one bad record never blocks a partition.

## Persistence and restart-safe duplicates

Storage sits behind `TradeRepository` (`src/recon/store.py`). The in-memory adapter is the default for unit tests. `SqlTradeRepository` (`src/recon/sql_store.py`) implements the same port for SQLite and PostgreSQL.

`DATABASE_URL` selects the adapter:

| URL | Store |
|---|---|
| unset | in-memory (process-local, lost on restart) |
| `sqlite:///./recon.db` | SQLite file, used for local runs and CI durability tests |
| `postgresql://recon:recon@localhost:5432/recon` | PostgreSQL |

Restart-safe `DUPLICATE` detection is the database constraint, not a process-local set:

```sql
UNIQUE (source, trade_ref)                              -- ingested trades
UNIQUE (topic, partition, "offset", payload_sha256)     -- Kafka consumer idempotency
```

Uniqueness is `(source, trade_ref)`, not `trade_ref` alone. A booking and a confirmation may share a reference; that is the normal match. The same side sending the same reference twice is a duplicate.

When a redelivered trade hits `UNIQUE (source, trade_ref)`, the adapter catches the unique violation (`IntegrityError` / SQLSTATE `23505`), records the extra copy, and returns `DUPLICATE`. The original row stays in `trades`, so reconciliation does not double-match. That still holds after the process is killed and a new matcher is pointed at the same database.

A redelivery is not always a byte-for-byte copy. The same `(source, trade_ref)` can arrive again with a different price, quantity or other terms. That second payload is stored in `trade_duplicates`, compared with the persisted original, and the differing fields are written into the `DUPLICATE` details and the `trade.duplicate` audit event (`stored=… incoming=…`). The original booking is left unchanged. Nothing about the conflict is dropped.

The consumer stores the trade and its Kafka offset in one transaction. If the process dies before that commit, neither exists and the redelivered record is processed as new; after it, the record is ignored.

A record counts as redelivered only when both its position and its bytes were stored before. A new Kafka cluster, or a recreated topic, starts again at offset 0, so checking the position alone against a database that remembers the old one would skip new trades with no error. With the hash in the key they are stored, and a record copied from the old cluster is either ignored or classified `DUPLICATE`. A database created before the hash existed is upgraded when the process starts. Its old rows keep an empty hash that matches nothing, so a record redelivered across that upgrade shows up as `DUPLICATE` instead of being ignored.

Each process uses one database connection, and a lock serializes the API's worker threads on it.

The matcher itself still takes an iterable of `Trade` objects and has no database driver. When it sees a repeated reference in that iterable, it records the same field discrepancies. Duplicate rows kept by the store are appended as `DUPLICATE` results after `reconcile()`.

Honest limits:
- SQLite is what CI and the local quickstart use for durability tests. PostgreSQL DDL with the same unique constraints is in `migrations/001_schema.sql`; the test suite exercises those constraints against PostgreSQL when a server is reachable.
- The audit log and the last reconciliation payload are still in memory. After a restart, trades and duplicate classifications survive in SQL; re-run `POST /recon/{date}` to rebuild the summary. `GET /audit/verify` starts a new chain.
- Kafka offset idempotency is stored, but the async consumer loop is still not covered by a broker integration test.

## Run it

```bash
pip install -e ".[dev]"
pytest                      # fails below 90% coverage
uvicorn recon.api:app --reload
```

Durable local store:

```bash
DATABASE_URL=sqlite:///./recon.db uvicorn recon.api:app --reload
```

Full stack (Redpanda + Postgres + API + consumer). Both processes read `DATABASE_URL` and share the Postgres store:

```bash
docker compose up --build
python scripts/produce_sample.py   # one messy trading day: a price break, a missing confirm, a DLQ message
```

Quick API tour:

```bash
curl -X POST localhost:8000/trades -H 'content-type: application/json' -d '{
  "source":"INTERNAL","trade_ref":"T1","isin":"US0378331005","side":"BUY",
  "quantity":"100","price":"189.25","currency":"USD","counterparty":"BROKER-A",
  "trade_date":"2026-11-26","settlement_date":"2026-11-27","executed_at":"2026-11-26T11:30:00-03:00"}'
curl -X POST localhost:8000/recon/2026-11-26
curl localhost:8000/recon/2026-11-26/breaks
curl localhost:8000/audit/verify
```

`POST /trades` returns `"status":"ACCEPTED"` or `"status":"DUPLICATE"`. A duplicate response includes `details` with any field that differs from the stored trade.

## Infrastructure (AWS, Terraform)

`infra/terraform` provisions:
- **ECS Fargate** services for the API and the consumer (deployment circuit breaker with automatic rollback)
- **MSK Serverless** with IAM auth; the task role may only read `trades.*`, write `trades.dlq` and use its own consumer group
- **RDS Postgres 16**, encrypted, master password managed by Secrets Manager (never in Terraform state)
- **ECR** with immutable tags and scan-on-push; CloudWatch logs

```bash
cd infra/terraform
terraform init
terraform plan -var image_tag=$(git rev-parse --short HEAD)
```

## CI

GitHub Actions runs `ruff`, the test suite on Python 3.11–3.13 with a 90% coverage gate, `terraform fmt/validate`, and a Docker build. The test job starts PostgreSQL so the unique-constraint adapter is checked against the same semantics as SQLite.

## Design notes

- The domain (models, matching, audit) has no framework or I/O dependencies; FastAPI, Kafka and SQL are adapters. That keeps the core unit-testable in milliseconds.
- Repositories and the audit store are `Protocol`s. In-memory versions ship for tests; `DATABASE_URL` switches trades to the SQL adapter. The Postgres schema is in `migrations/`.
- Tolerances are explicit and per-run, because what counts as a break is a business decision, not a constant.

---
Built by [Nardi Tech](https://narditech.com).
