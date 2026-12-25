from datetime import date
from decimal import Decimal

import pytest

from recon.matching import Tolerances, reconcile, summarize
from recon.models import BreakType, Side, Source


def statuses(results):
    return sorted(r.status for r in results)


def test_exact_reference_match(make_trade):
    results = reconcile([make_trade(), make_trade(source=Source.EXTERNAL)])
    assert statuses(results) == [BreakType.MATCHED]


def test_price_within_half_bps_tolerance_matches(make_trade):
    # 189.25 vs 189.259 -> ~0.48 bps
    results = reconcile([make_trade(), make_trade(source=Source.EXTERNAL, price=Decimal("189.259"))])
    assert statuses(results) == [BreakType.MATCHED]


def test_price_break_reports_bps(make_trade):
    results = reconcile([make_trade(), make_trade(source=Source.EXTERNAL, price=Decimal("189.50"))])
    (r,) = results
    assert r.status is BreakType.PRICE_BREAK
    assert r.details["diff_bps"] == "13.19"


def test_quantity_break(make_trade):
    results = reconcile([make_trade(), make_trade(source=Source.EXTERNAL, quantity=Decimal("90"))])
    (r,) = results
    assert r.status is BreakType.QUANTITY_BREAK
    assert r.details["diff"] == "10"


def test_quantity_tolerance(make_trade):
    tol = Tolerances(quantity_abs=Decimal("1"))
    results = reconcile([make_trade(), make_trade(source=Source.EXTERNAL, quantity=Decimal("99"))], tol)
    assert statuses(results) == [BreakType.MATCHED]


def test_settlement_date_break(make_trade):
    results = reconcile([make_trade(), make_trade(source=Source.EXTERNAL, settlement_date=date(2026, 11, 28))])
    assert statuses(results) == [BreakType.SETTLEMENT_DATE_BREAK]


def test_economic_match_when_references_differ(make_trade):
    results = reconcile([make_trade(ref="OUR-1"), make_trade(source=Source.EXTERNAL, ref="BRK-9")])
    (r,) = results
    assert r.status is BreakType.MATCHED
    assert (r.internal_ref, r.external_ref) == ("OUR-1", "BRK-9")


def test_economic_match_picks_closest_quantity(make_trade):
    results = reconcile(
        [
            make_trade(ref="OUR-1", quantity=Decimal("100")),
            make_trade(source=Source.EXTERNAL, ref="BRK-1", quantity=Decimal("50")),
            make_trade(source=Source.EXTERNAL, ref="BRK-2", quantity=Decimal("100")),
        ]
    )
    matched = [r for r in results if r.status is BreakType.MATCHED]
    assert matched[0].external_ref == "BRK-2"
    assert any(r.status is BreakType.MISSING_INTERNAL and r.external_ref == "BRK-1" for r in results)


def test_missing_on_each_side(make_trade):
    results = reconcile(
        [
            make_trade(ref="OUR-1"),
            make_trade(source=Source.EXTERNAL, ref="BRK-1", isin="US5949181045"),
        ]
    )
    assert statuses(results) == [BreakType.MISSING_EXTERNAL, BreakType.MISSING_INTERNAL]


def test_duplicates_are_flagged_not_double_matched(make_trade):
    results = reconcile([make_trade(), make_trade(), make_trade(source=Source.EXTERNAL)])
    assert statuses(results) == [BreakType.DUPLICATE, BreakType.MATCHED]


def test_duplicate_with_different_price_records_the_discrepancy(make_trade):
    results = reconcile([make_trade(), make_trade(price=Decimal("190.00")), make_trade(source=Source.EXTERNAL)])
    duplicate = next(r for r in results if r.status is BreakType.DUPLICATE)
    assert duplicate.details["price"] == "stored=189.25 incoming=190"
    assert duplicate.details["source"] == "INTERNAL"


def test_every_trade_accounted_for(make_trade):
    trades = [make_trade(ref=f"I{i}") for i in range(5)] + [
        make_trade(source=Source.EXTERNAL, ref=f"E{i}", quantity=Decimal(100 + i)) for i in range(3)
    ]
    results = reconcile(trades)
    internal_refs = {r.internal_ref for r in results if r.internal_ref}
    external_refs = {r.external_ref for r in results if r.external_ref}
    assert internal_refs == {f"I{i}" for i in range(5)}
    assert external_refs == {f"E{i}" for i in range(3)}


def test_summary_counts_every_status(make_trade):
    summary = summarize(reconcile([make_trade(), make_trade(source=Source.EXTERNAL)]))
    assert summary["MATCHED"] == 1
    assert set(summary) == {b.value for b in BreakType}


@pytest.mark.parametrize(
    ("field", "value", "detail"),
    [
        ("isin", "US5949181045", "internal=US0378331005 external=US5949181045"),
        ("side", Side.SELL, "internal=BUY external=SELL"),
        ("counterparty", "BROKER-B", "internal=BROKER-A external=BROKER-B"),
        ("currency", "EUR", "internal=USD external=EUR"),
        ("trade_date", date(2026, 11, 25), "internal=2026-11-26 external=2026-11-25"),
    ],
)
def test_same_reference_with_different_terms_is_a_break(make_trade, field, value, detail):
    results = reconcile([make_trade(), make_trade(source=Source.EXTERNAL, **{field: value})])
    assert statuses(results) == [BreakType.TERMS_BREAK]
    assert results[0].details == {field: detail}


def test_same_reference_ignores_counterparty_case(make_trade):
    results = reconcile([make_trade(), make_trade(source=Source.EXTERNAL, counterparty="broker-a")])
    assert statuses(results) == [BreakType.MATCHED]
