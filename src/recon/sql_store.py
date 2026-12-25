"""SQL persistence adapter: SQLite for local/CI files, PostgreSQL for shared storage.

Restart-safe duplicate detection is the database ``UNIQUE (source, trade_ref)``
constraint. A unique violation is classified as ``DUPLICATE``; it is not raised
to the caller and the original row is left untouched so matching cannot double-count.
"""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from .models import Side, Source, Trade
from .store import IngestStatus, KafkaOffset, OffsetAlreadyConsumed

_TRADE_COLUMNS = (
    "source, trade_ref, isin, side, quantity, price, currency, counterparty, trade_date, settlement_date, executed_at"
)

_INSERT_OFFSET = 'INSERT INTO consumed_offsets (topic, partition, "offset", payload_sha256) VALUES (?, ?, ?, ?)'

SQLITE_SCHEMA = """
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
"""

POSTGRES_SCHEMA = """
CREATE TABLE IF NOT EXISTS trades (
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
CREATE INDEX IF NOT EXISTS trades_by_date ON trades (trade_date, source);
CREATE TABLE IF NOT EXISTS trade_duplicates (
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
CREATE INDEX IF NOT EXISTS trade_duplicates_by_date ON trade_duplicates (trade_date, source);
CREATE TABLE IF NOT EXISTS consumed_offsets (
    topic           TEXT        NOT NULL,
    partition       INTEGER     NOT NULL,
    "offset"        BIGINT      NOT NULL,
    payload_sha256  TEXT        NOT NULL DEFAULT '',
    consumed_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (topic, partition, "offset", payload_sha256)
);
"""

# Databases created before payload_sha256 keep the old table, because of IF NOT
# EXISTS. Their rows get an empty hash, which matches no record: a redelivery
# from before the upgrade is reported as DUPLICATE, and no new trade is skipped.
_UPGRADE_SQLITE_OFFSETS = (
    "ALTER TABLE consumed_offsets RENAME TO consumed_offsets_before_hash",
    SQLITE_SCHEMA[SQLITE_SCHEMA.index("CREATE TABLE IF NOT EXISTS consumed_offsets") :],
    'INSERT INTO consumed_offsets (topic, partition, "offset", consumed_at) '
    'SELECT topic, partition, "offset", consumed_at FROM consumed_offsets_before_hash',
    "DROP TABLE consumed_offsets_before_hash",
)


def is_unique_violation(exc: BaseException) -> bool:
    """True for SQLite UNIQUE failures and PostgreSQL SQLSTATE 23505."""
    sqlstate = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
    if sqlstate == "23505":
        return True
    if isinstance(exc, sqlite3.IntegrityError):
        message = str(exc).upper()
        return "UNIQUE" in message
    cause = getattr(exc, "__cause__", None)
    if cause is not None and cause is not exc:
        return is_unique_violation(cause)
    return False


def parse_database_url(url: str) -> tuple[str, str]:
    """Return ``(dialect, target)`` for ``sqlite:///`` or ``postgresql://`` URLs."""
    raw = url.strip()
    if raw.startswith("sqlite:///"):
        path = raw[len("sqlite:///") :]
        if path == ":memory:":
            return "sqlite", ":memory:"
        if path.startswith("/"):
            return "sqlite", path
        return "sqlite", path
    parsed = urlparse(raw)
    scheme = parsed.scheme.lower()
    if scheme in {"postgres", "postgresql"}:
        return "postgresql", raw.replace("postgres://", "postgresql://", 1)
    raise ValueError(f"unsupported DATABASE_URL scheme: {url!r}")


def _sqlite_path(target: str) -> str:
    if target == ":memory:":
        return ":memory:"
    path = Path(unquote(target))
    if path.parent and str(path.parent) not in {".", ""}:
        path.parent.mkdir(parents=True, exist_ok=True)
    return str(path)


def _as_date(value: Any) -> date:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    return date.fromisoformat(str(value)[:10])


def _as_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    text = str(value).replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _row_to_trade(row: Any) -> Trade:
    mapping = row if isinstance(row, dict) else dict(row)
    return Trade(
        source=Source(mapping["source"]),
        trade_ref=mapping["trade_ref"],
        isin=str(mapping["isin"]).strip(),
        side=Side(mapping["side"]),
        quantity=Decimal(str(mapping["quantity"])),
        price=Decimal(str(mapping["price"])),
        currency=str(mapping["currency"]).strip(),
        counterparty=mapping["counterparty"],
        trade_date=_as_date(mapping["trade_date"]),
        settlement_date=_as_date(mapping["settlement_date"]),
        executed_at=_as_datetime(mapping["executed_at"]),
    )


def _trade_params(trade: Trade) -> tuple[Any, ...]:
    return (
        trade.source.value,
        trade.trade_ref,
        trade.isin,
        trade.side.value,
        str(trade.quantity),
        str(trade.price),
        trade.currency,
        trade.counterparty,
        trade.trade_date.isoformat(),
        trade.settlement_date.isoformat(),
        trade.executed_at.astimezone(UTC).isoformat(),
    )


class SqlTradeRepository:
    """DB-API store that treats a unique violation as ``DUPLICATE``."""

    def __init__(self, connection: Any, dialect: str) -> None:
        self._conn = connection
        self.dialect = dialect
        # FastAPI runs sync endpoints in a thread pool and they all share this
        # connection. Without the lock, one thread's rollback discards another
        # thread's insert after its caller was already told ACCEPTED.
        self._lock = threading.RLock()
        self._apply_schema()

    @classmethod
    def from_url(cls, url: str) -> SqlTradeRepository:
        dialect, target = parse_database_url(url)
        if dialect == "sqlite":
            conn = sqlite3.connect(_sqlite_path(target), check_same_thread=False, timeout=30)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA busy_timeout = 30000")
            return cls(conn, dialect)
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError as exc:  # pragma: no cover - optional extra, exercised when installed
            raise RuntimeError(
                "postgresql:// DATABASE_URL requires psycopg; pip install 'trade-recon[postgres]'"
            ) from exc
        conn = psycopg.connect(target, row_factory=dict_row)
        conn.autocommit = True
        return cls(conn, dialect)

    def close(self) -> None:
        self._conn.close()

    def _placeholder(self) -> str:
        return "?" if self.dialect == "sqlite" else "%s"

    def _q(self, sql: str) -> str:
        if self.dialect == "sqlite":
            return sql
        return sql.replace("?", "%s")

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        """Hold the connection and commit everything inside, or nothing."""
        with self._lock:
            if self.dialect == "sqlite":
                try:
                    yield
                    self._conn.commit()
                except BaseException:
                    self._conn.rollback()
                    raise
            else:
                with self._conn.transaction():
                    yield

    def _insert_unique(self, sql: str, params: tuple[Any, ...]) -> bool:
        """Insert one row. False when a UNIQUE constraint refuses it.

        PostgreSQL aborts the transaction on a violation, so the insert gets a
        savepoint. SQLite undoes only the failed statement.
        """
        try:
            if self.dialect == "sqlite":
                self._execute(sql, params)
            else:
                with self._conn.transaction():
                    self._execute(sql, params)
        except Exception as exc:
            if not is_unique_violation(exc):
                raise
            return False
        return True

    def _execute(self, sql: str, params: tuple[Any, ...] = ()) -> Any:
        cur = self._conn.cursor()
        cur.execute(self._q(sql), params)
        return cur

    def _query(self, sql: str, params: tuple[Any, ...]) -> list[Any]:
        with self._lock:
            return self._execute(sql, params).fetchall()

    def _apply_schema(self) -> None:
        if self.dialect == "sqlite":
            with self._lock:
                self._conn.executescript(SQLITE_SCHEMA)
                self._conn.commit()
                if not self._offsets_have_hash():
                    self._upgrade_sqlite_offsets()
            return
        with self._transaction():
            for statement in POSTGRES_SCHEMA.split(";"):
                stmt = statement.strip()
                if stmt:
                    self._execute(stmt)
            # A database created before UNIQUE (source, trade_ref) existed keeps
            # its old table, because of IF NOT EXISTS, and would accept every
            # redelivery. Add the constraint; it fails loudly on existing copies.
            has_unique = self._execute(
                "SELECT 1 FROM pg_constraint WHERE conrelid = 'trades'::regclass AND contype = 'u'"
            ).fetchone()
            if has_unique is None:
                self._execute("ALTER TABLE trades ADD UNIQUE (source, trade_ref)")
            if not self._offsets_have_hash():
                self._upgrade_postgres_offsets()

    def _offsets_have_hash(self) -> bool:
        if self.dialect == "sqlite":
            columns = self._execute("SELECT name FROM pragma_table_info('consumed_offsets')").fetchall()
            return any(row["name"] == "payload_sha256" for row in columns)
        found = self._execute(
            "SELECT 1 FROM pg_attribute WHERE attrelid = 'consumed_offsets'::regclass AND attname = 'payload_sha256'"
        ).fetchone()
        return found is not None

    def _upgrade_sqlite_offsets(self) -> None:
        # SQLite cannot drop a UNIQUE constraint, so the table is rebuilt.
        with self._transaction():
            self._execute("BEGIN IMMEDIATE")
            if not self._offsets_have_hash():  # another process may have done it while we waited
                for statement in _UPGRADE_SQLITE_OFFSETS:
                    self._execute(statement)

    def _upgrade_postgres_offsets(self) -> None:
        self._execute("LOCK TABLE consumed_offsets IN ACCESS EXCLUSIVE MODE")
        if self._offsets_have_hash():  # the API and the consumer may start together
            return
        self._execute("ALTER TABLE consumed_offsets ADD COLUMN payload_sha256 TEXT NOT NULL DEFAULT ''")
        old = self._execute(
            "SELECT conname FROM pg_constraint WHERE conrelid = 'consumed_offsets'::regclass AND contype = 'u'"
        ).fetchall()
        for row in old:
            self._execute(f'ALTER TABLE consumed_offsets DROP CONSTRAINT "{row["conname"]}"')
        self._execute('ALTER TABLE consumed_offsets ADD UNIQUE (topic, partition, "offset", payload_sha256)')

    def add(self, trade: Trade, offset: KafkaOffset | None = None) -> IngestStatus:
        values = f"({_TRADE_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        with self._transaction():
            if offset is not None and not self._insert_unique(_INSERT_OFFSET, offset):
                raise OffsetAlreadyConsumed(offset)
            if self._insert_unique(f"INSERT INTO trades {values}", _trade_params(trade)):
                return IngestStatus.ACCEPTED
            self._execute(f"INSERT INTO trade_duplicates {values}", _trade_params(trade))
            return IngestStatus.DUPLICATE

    def get(self, source: Source, trade_ref: str) -> Trade | None:
        rows = self._query(
            f"SELECT {_TRADE_COLUMNS} FROM trades WHERE source = ? AND trade_ref = ?",
            (source.value, trade_ref),
        )
        row = rows[0] if rows else None
        return _row_to_trade(row) if row is not None else None

    def by_trade_date(self, trade_date: date) -> list[Trade]:
        return self._load("trades", trade_date)

    def duplicates_by_trade_date(self, trade_date: date) -> list[Trade]:
        # A conflicting redelivery may carry a different trade_date; still surface
        # it on the original day's reconciliation so the discrepancy is not hidden.
        cols = ", ".join(f"d.{name.strip()}" for name in _TRADE_COLUMNS.split(","))
        date_param: Any = trade_date.isoformat() if self.dialect == "sqlite" else trade_date
        rows = self._query(
            f"SELECT {cols} FROM trade_duplicates d "
            "JOIN trades t ON t.source = d.source AND t.trade_ref = d.trade_ref "
            "WHERE d.trade_date = ? OR t.trade_date = ? ORDER BY d.id",
            (date_param, date_param),
        )
        return [_row_to_trade(row) for row in rows]

    def _load(self, table: str, trade_date: date) -> list[Trade]:
        sql = f"SELECT {_TRADE_COLUMNS} FROM {table} WHERE trade_date = ? ORDER BY id"
        date_param: Any = trade_date.isoformat() if self.dialect == "sqlite" else trade_date
        return [_row_to_trade(row) for row in self._query(sql, (date_param,))]

    def already_consumed(self, at: KafkaOffset) -> bool:
        return bool(
            self._query(
                "SELECT 1 FROM consumed_offsets "
                'WHERE topic = ? AND partition = ? AND "offset" = ? AND payload_sha256 = ?',
                at,
            )
        )
