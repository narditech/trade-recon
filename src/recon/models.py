"""Domain models for trade reconciliation.

Monetary values and quantities use ``Decimal`` end to end: floats are never
accepted, so a price like 101.105 is compared exactly, not as 101.10499999.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, field_validator


class Side(StrEnum):
    BUY = "BUY"
    SELL = "SELL"


class Source(StrEnum):
    INTERNAL = "INTERNAL"  # our booking system
    EXTERNAL = "EXTERNAL"  # broker / custodian confirmation


class Trade(BaseModel):
    """A single trade record as seen by one side of the reconciliation."""

    model_config = ConfigDict(frozen=True)

    source: Source
    trade_ref: str = Field(min_length=1, max_length=64)
    isin: str = Field(pattern=r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$")
    side: Side
    quantity: Decimal = Field(gt=0)
    price: Decimal = Field(gt=0)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    counterparty: str = Field(min_length=1, max_length=64)
    trade_date: date
    settlement_date: date
    executed_at: datetime

    @field_validator("quantity", "price", mode="before")
    @classmethod
    def _reject_floats(cls, value: object) -> object:
        if isinstance(value, float):
            raise ValueError("use strings or Decimal for monetary values, not float")
        return value

    @field_validator("executed_at")
    @classmethod
    def _normalize_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("executed_at must be timezone-aware")
        return value.astimezone(UTC)

    @field_validator("settlement_date")
    @classmethod
    def _settles_after_trade(cls, value: date, info) -> date:  # type: ignore[no-untyped-def]
        trade_date = info.data.get("trade_date")
        if trade_date and value < trade_date:
            raise ValueError("settlement_date cannot be before trade_date")
        return value

    @property
    def notional(self) -> Decimal:
        return self.quantity * self.price

    @property
    def match_key(self) -> tuple[str, str, str, date, str]:
        """Economic key used when references differ between systems."""
        return (self.isin, self.side.value, self.counterparty.upper(), self.trade_date, self.currency)


class BreakType(StrEnum):
    MATCHED = "MATCHED"
    TERMS_BREAK = "TERMS_BREAK"  # same reference, different instrument, side, counterparty, date or currency
    PRICE_BREAK = "PRICE_BREAK"
    QUANTITY_BREAK = "QUANTITY_BREAK"
    SETTLEMENT_DATE_BREAK = "SETTLEMENT_DATE_BREAK"
    MISSING_EXTERNAL = "MISSING_EXTERNAL"  # we booked it, broker did not confirm
    MISSING_INTERNAL = "MISSING_INTERNAL"  # broker confirmed, we never booked it
    DUPLICATE = "DUPLICATE"


class ReconResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    status: BreakType
    internal_ref: str | None = None
    external_ref: str | None = None
    isin: str
    details: dict[str, str] = Field(default_factory=dict)

    @property
    def is_break(self) -> bool:
        return self.status is not BreakType.MATCHED
