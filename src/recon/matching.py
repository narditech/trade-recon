"""Matching engine.

Two passes:
1. exact pass on ``trade_ref`` (both systems carry the same reference);
2. economic pass on ``Trade.match_key`` for the leftovers, choosing the
   candidate with the closest quantity, then the closest price.

A shared reference only says the two records *claim* to be the same trade.
``compare`` still checks that instrument, side, counterparty and currency agree
before it looks at quantity, price and settlement date.

Every input trade ends up in exactly one ``ReconResult``.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal

from .models import BreakType, ReconResult, Source, Trade

BPS = Decimal("0.0001")


@dataclass(frozen=True)
class Tolerances:
    price_bps: Decimal = Decimal("0.5")  # half a basis point
    quantity_abs: Decimal = Decimal("0")  # quantities must match exactly by default


def _price_diff_bps(a: Decimal, b: Decimal) -> Decimal:
    return (abs(a - b) / b) / BPS


def _term_mismatches(internal: Trade, external: Trade) -> dict[str, str]:
    """Fields that define *which* trade this is, where the two sides disagree."""
    pairs = {
        "isin": (internal.isin, external.isin),
        "side": (internal.side.value, external.side.value),
        "counterparty": (internal.counterparty.upper(), external.counterparty.upper()),
        "trade_date": (internal.trade_date.isoformat(), external.trade_date.isoformat()),
        "currency": (internal.currency, external.currency),
    }
    return {name: f"internal={ours} external={theirs}" for name, (ours, theirs) in pairs.items() if ours != theirs}


def _decimal_text(value: Decimal) -> str:
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def field_discrepancies(stored: Trade, incoming: Trade) -> dict[str, str]:
    """Fields where a redelivered trade disagrees with the copy already kept.

    ``UNIQUE (source, trade_ref)`` rejects the second insert even when price,
    quantity or other terms changed. Those differences must stay visible.
    """
    pairs: dict[str, tuple[object, object, str, str]] = {
        "isin": (stored.isin, incoming.isin, stored.isin, incoming.isin),
        "side": (stored.side, incoming.side, stored.side.value, incoming.side.value),
        "quantity": (
            stored.quantity,
            incoming.quantity,
            _decimal_text(stored.quantity),
            _decimal_text(incoming.quantity),
        ),
        "price": (stored.price, incoming.price, _decimal_text(stored.price), _decimal_text(incoming.price)),
        "currency": (stored.currency, incoming.currency, stored.currency, incoming.currency),
        "counterparty": (stored.counterparty, incoming.counterparty, stored.counterparty, incoming.counterparty),
        "trade_date": (
            stored.trade_date,
            incoming.trade_date,
            stored.trade_date.isoformat(),
            incoming.trade_date.isoformat(),
        ),
        "settlement_date": (
            stored.settlement_date,
            incoming.settlement_date,
            stored.settlement_date.isoformat(),
            incoming.settlement_date.isoformat(),
        ),
        "executed_at": (
            stored.executed_at,
            incoming.executed_at,
            stored.executed_at.isoformat(),
            incoming.executed_at.isoformat(),
        ),
    }
    return {
        name: f"stored={shown_stored} incoming={shown_incoming}"
        for name, (left, right, shown_stored, shown_incoming) in pairs.items()
        if left != right
    }


def compare(internal: Trade, external: Trade, tol: Tolerances) -> ReconResult:
    """Compare two trades that were already paired."""
    base = {"internal_ref": internal.trade_ref, "external_ref": external.trade_ref, "isin": internal.isin}

    # Pass 2 pairs on these fields, so this can only fire on a shared reference.
    mismatches = _term_mismatches(internal, external)
    if mismatches:
        return ReconResult(status=BreakType.TERMS_BREAK, details=mismatches, **base)

    qty_diff = abs(internal.quantity - external.quantity)
    if qty_diff > tol.quantity_abs:
        return ReconResult(
            status=BreakType.QUANTITY_BREAK,
            details={"internal": str(internal.quantity), "external": str(external.quantity), "diff": str(qty_diff)},
            **base,
        )

    diff_bps = _price_diff_bps(internal.price, external.price)
    if diff_bps > tol.price_bps:
        return ReconResult(
            status=BreakType.PRICE_BREAK,
            details={
                "internal": str(internal.price),
                "external": str(external.price),
                "diff_bps": str(diff_bps.quantize(Decimal("0.01"))),
            },
            **base,
        )

    if internal.settlement_date != external.settlement_date:
        return ReconResult(
            status=BreakType.SETTLEMENT_DATE_BREAK,
            details={
                "internal": internal.settlement_date.isoformat(),
                "external": external.settlement_date.isoformat(),
            },
            **base,
        )

    return ReconResult(status=BreakType.MATCHED, **base)


def reconcile(trades: Iterable[Trade], tol: Tolerances | None = None) -> list[ReconResult]:
    tol = tol or Tolerances()
    results: list[ReconResult] = []

    internal: dict[str, Trade] = {}
    external: dict[str, Trade] = {}
    for t in trades:
        book = internal if t.source is Source.INTERNAL else external
        if t.trade_ref in book:
            details = {"source": t.source.value, **field_discrepancies(book[t.trade_ref], t)}
            results.append(
                ReconResult(
                    status=BreakType.DUPLICATE,
                    internal_ref=t.trade_ref if t.source is Source.INTERNAL else None,
                    external_ref=t.trade_ref if t.source is Source.EXTERNAL else None,
                    isin=t.isin,
                    details=details,
                )
            )
            continue
        book[t.trade_ref] = t

    # Pass 1: same reference on both sides.
    for ref in sorted(set(internal) & set(external)):
        results.append(compare(internal.pop(ref), external.pop(ref), tol))

    # Pass 2: economic key.
    candidates: dict[tuple, list[Trade]] = defaultdict(list)
    for t in external.values():
        candidates[t.match_key].append(t)

    for ref in sorted(internal):
        trade = internal[ref]
        pool = candidates.get(trade.match_key, [])
        if not pool:
            results.append(ReconResult(status=BreakType.MISSING_EXTERNAL, internal_ref=ref, isin=trade.isin))
            continue
        best = min(pool, key=lambda e: (abs(e.quantity - trade.quantity), abs(e.price - trade.price), e.trade_ref))
        pool.remove(best)
        results.append(compare(trade, best, tol))

    for pool in candidates.values():
        for leftover in sorted(pool, key=lambda e: e.trade_ref):
            results.append(
                ReconResult(status=BreakType.MISSING_INTERNAL, external_ref=leftover.trade_ref, isin=leftover.isin)
            )

    return results


def summarize(results: Iterable[ReconResult]) -> dict[str, int]:
    summary: dict[str, int] = {b.value: 0 for b in BreakType}
    for r in results:
        summary[r.status.value] += 1
    return summary
