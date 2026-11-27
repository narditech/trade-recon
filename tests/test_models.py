from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

import pytest
from pydantic import ValidationError

from recon.models import BreakType, ReconResult, Source


def test_notional_is_exact_decimal(make_trade):
    t = make_trade(quantity=Decimal("3"), price=Decimal("0.1"))
    assert t.notional == Decimal("0.3")


def test_rejects_float_prices(make_trade):
    with pytest.raises(ValidationError, match="not float"):
        make_trade(price=189.25)


def test_rejects_naive_datetimes(make_trade):
    with pytest.raises(ValidationError, match="timezone-aware"):
        make_trade(executed_at=datetime(2026, 11, 26, 14, 30))


def test_normalizes_execution_time_to_utc(make_trade):
    sao_paulo = timezone(timedelta(hours=-3))
    t = make_trade(executed_at=datetime(2026, 11, 26, 11, 30, tzinfo=sao_paulo))
    assert t.executed_at == datetime(2026, 11, 26, 14, 30, tzinfo=UTC)


def test_settlement_cannot_precede_trade_date(make_trade):
    with pytest.raises(ValidationError, match="settlement_date"):
        make_trade(settlement_date=date(2026, 11, 25))


def test_invalid_isin(make_trade):
    with pytest.raises(ValidationError):
        make_trade(isin="NOT-AN-ISIN")


def test_match_key_ignores_counterparty_case(make_trade):
    a = make_trade(counterparty="broker-a")
    b = make_trade(source=Source.EXTERNAL, counterparty="BROKER-A")
    assert a.match_key == b.match_key


def test_result_is_break():
    assert not ReconResult(status=BreakType.MATCHED, isin="X").is_break
    assert ReconResult(status=BreakType.PRICE_BREAK, isin="X").is_break
