-- Trades as received from each side. NUMERIC keeps exact decimal precision.
-- UNIQUE (source, trade_ref) is the restart-safe duplicate check: a redelivered
-- booking or confirmation cannot be inserted twice, even after the process dies.
CREATE TABLE trades (
    id              BIGSERIAL PRIMARY KEY,
    source          TEXT        NOT NULL CHECK (source IN ('INTERNAL', 'EXTERNAL')),
    trade_ref       TEXT        NOT NULL,
    isin            CHAR(12)    NOT NULL,
    side            TEXT        NOT NULL CHECK (side IN ('BUY', 'SELL')),
    quantity        NUMERIC(28, 8) NOT NULL CHECK (quantity > 0),
    price           NUMERIC(28, 10) NOT NULL CHECK (price > 0),
    currency        CHAR(3)     NOT NULL,
    counterparty    TEXT        NOT NULL,
    trade_date      DATE        NOT NULL,
    settlement_date DATE        NOT NULL,
    executed_at     TIMESTAMPTZ NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, trade_ref)
);
CREATE INDEX trades_by_date ON trades (trade_date, source);

-- Redeliveries that lost the UNIQUE race. Kept so reconciliation can still
-- report DUPLICATE after a restart instead of silently dropping the second copy.
CREATE TABLE trade_duplicates (
    id              BIGSERIAL PRIMARY KEY,
    source          TEXT        NOT NULL CHECK (source IN ('INTERNAL', 'EXTERNAL')),
    trade_ref       TEXT        NOT NULL,
    isin            CHAR(12)    NOT NULL,
    side            TEXT        NOT NULL CHECK (side IN ('BUY', 'SELL')),
    quantity        NUMERIC(28, 8) NOT NULL CHECK (quantity > 0),
    price           NUMERIC(28, 10) NOT NULL CHECK (price > 0),
    currency        CHAR(3)     NOT NULL,
    counterparty    TEXT        NOT NULL,
    trade_date      DATE        NOT NULL,
    settlement_date DATE        NOT NULL,
    executed_at     TIMESTAMPTZ NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX trade_duplicates_by_date ON trade_duplicates (trade_date, source);

-- Kafka consumer idempotency: the same record is stored once. A new cluster starts
-- again at offset 0, so the hash of the record's bytes is part of its identity.
CREATE TABLE consumed_offsets (
    topic           TEXT        NOT NULL,
    partition       INTEGER     NOT NULL,
    "offset"        BIGINT      NOT NULL,
    payload_sha256  TEXT        NOT NULL DEFAULT '',
    consumed_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (topic, partition, "offset", payload_sha256)
);

-- Append-only audit log: hash-chained, no UPDATE/DELETE allowed.
CREATE TABLE audit_log (
    seq         BIGINT      PRIMARY KEY,
    event       TEXT        NOT NULL,
    payload     JSONB       NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    prev_hash   CHAR(64)    NOT NULL,
    hash        CHAR(64)    NOT NULL UNIQUE
);

CREATE FUNCTION audit_log_immutable() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is append-only';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER audit_log_no_update
    BEFORE UPDATE OR DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION audit_log_immutable();
