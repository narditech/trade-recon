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

The diagram is the target design. Today the store is in memory, one per process; see [Run it](#run-it).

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
- In Postgres, a trigger blocks `UPDATE`/`DELETE` on `audit_log` (`migrations/001_schema.sql`).

**Ingestion** (`src/recon/consumer.py`)
- `aiokafka` consumer with manual commits (at-least-once). The matcher catches duplicates.
- Invalid payloads go to `trades.dlq` with the validation error, so one bad record never blocks a partition.

## Run it

```bash
pip install -e ".[dev]"
pytest                      # fails below 90% coverage
uvicorn recon.api:app --reload
```

Full stack (Redpanda + Postgres + API + consumer):

```bash
docker compose up --build
python scripts/produce_sample.py   # one messy trading day: a price break, a missing confirm, a DLQ message
```

Each process keeps its trades in its own memory: `ReconService()` uses the in-memory stores, and nothing reads `DATABASE_URL` yet. So the consumer validates and stores what comes from Kafka, but the API container does not see it. Load trades into the API with `POST /trades`, as below. Sharing one store takes a Postgres implementation of the repository and audit protocols; the schema it would use is in `migrations/`.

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

GitHub Actions runs `ruff`, the test suite on Python 3.11–3.13 with a 90% coverage gate, `terraform fmt/validate`, and a Docker build.

## Design notes

- The domain (models, matching, audit) has no framework or I/O dependencies; FastAPI and Kafka are thin adapters. That keeps the core unit-testable in milliseconds.
- Repositories and the audit store are `Protocol`s. In-memory versions ship for tests; the Postgres schema is in `migrations/`.
- Tolerances are explicit and per-run, because what counts as a break is a business decision, not a constant.

---
Built by [Nardi Tech](https://narditech.com).
