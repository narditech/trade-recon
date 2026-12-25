-- SQLite equivalent of 001_schema.sql for local files and CI durability tests.
-- Same uniqueness rules: UNIQUE (source, trade_ref) and UNIQUE (topic, partition, offset, payload_sha256).
-- Decimals are stored as TEXT so a round trip does not go through binary float.

CREATE TABLE IF NOT EXISTS trades (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source          TEXT        NOT NULL CHECK (source IN ('INTERNAL', 'EXTERNAL')),
    trade_ref       TEXT        NOT NULL,
    isin            TEXT        NOT NULL,
    side            TEXT        NOT NULL CHECK (side IN ('BUY', 'SELL')),
    quantity        TEXT        NOT NULL,
    price           TEXT        NOT NULL,
    currency        TEXT        NOT NULL,
    counterparty    TEXT        NOT NULL,
    trade_date      TEXT        NOT NULL,
    settlement_date TEXT        NOT NULL,
    executed_at     TEXT        NOT NULL,
    received_at     TEXT        NOT NULL DEFAULT (datetime('now')),
    UNIQUE (source, trade_ref)
);
CREATE INDEX IF NOT EXISTS trades_by_date ON trades (trade_date, source);

CREATE TABLE IF NOT EXISTS trade_duplicates (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source          TEXT        NOT NULL CHECK (source IN ('INTERNAL', 'EXTERNAL')),
    trade_ref       TEXT        NOT NULL,
    isin            TEXT        NOT NULL,
    side            TEXT        NOT NULL CHECK (side IN ('BUY', 'SELL')),
    quantity        TEXT        NOT NULL,
    price           TEXT        NOT NULL,
    currency        TEXT        NOT NULL,
    counterparty    TEXT        NOT NULL,
    trade_date      TEXT        NOT NULL,
    settlement_date TEXT        NOT NULL,
    executed_at     TEXT        NOT NULL,
    received_at     TEXT        NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS trade_duplicates_by_date ON trade_duplicates (trade_date, source);

CREATE TABLE IF NOT EXISTS consumed_offsets (
    topic           TEXT        NOT NULL,
    partition       INTEGER     NOT NULL,
    "offset"        INTEGER     NOT NULL,
    payload_sha256  TEXT        NOT NULL DEFAULT '',
    consumed_at     TEXT        NOT NULL DEFAULT (datetime('now')),
    UNIQUE (topic, partition, "offset", payload_sha256)
);
