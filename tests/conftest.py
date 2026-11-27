from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from recon.models import Side, Source, Trade


@pytest.fixture
def make_trade():
    def _make(source: Source = Source.INTERNAL, ref: str = "T1", **overrides) -> Trade:
        data = dict(
            source=source,
            trade_ref=ref,
            isin="US0378331005",
            side=Side.BUY,
            quantity=Decimal("100"),
            price=Decimal("189.25"),
            currency="USD",
            counterparty="BROKER-A",
            trade_date=date(2026, 11, 26),
            settlement_date=date(2026, 11, 27),
            executed_at=datetime(2026, 11, 26, 14, 30, tzinfo=UTC),
        )
        data.update(overrides)
        return Trade(**data)

    return _make
