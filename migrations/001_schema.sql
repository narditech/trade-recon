-- Trades as received from each side. NUMERIC keeps exact decimal precision.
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
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX trades_by_date ON trades (trade_date, source);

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
