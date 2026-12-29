"""What the promotions screen proposes for each listing, and what it shows next to it."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from tiny_mirror.api.routers.ml_promo_board import LimitsIn
from tiny_mirror.api.routers.ml_promo_rules import PromoRulesIn
from tiny_mirror.services.promo_board_service import (
    BoardRow,
    Kind,
    build_board,
    confirmation,
    counts,
    discount_pct,
    serialize_row,
)
from tiny_mirror.services.promo_margin_service import Limits, MarginRules
from tiny_mirror.services.promo_suggestion_service import Action, ActivePromo, Fees, Listing, Offer

pytestmark = pytest.mark.unit

NOW = datetime(2026, 12, 29, 12, tzinfo=UTC)
RULES = MarginRules(Decimal(10), Decimal(5), discount_pct=Decimal(30), max_discount_pct=Decimal(35))
# At R$ 100: cost 40 + commission 10 + tax 11.50 + freight 5 leaves 33.50.
# At R$ 70 (30% off): 9.95 left, 14.2%. At R$ 65: 6.02, 9.3%.
FEES = Fees(Decimal(40), Decimal(10), [{"min": 0, "max": None, "cost": 5}])


def _listing(**changes: Any) -> Listing:
    base = Listing(
        mlb_id="MLB1",
        sku="SKU",
        title="Kit 7 caixas",
        thumbnail=None,
        permalink=None,
        full_price=Decimal(100),
        stock=20,
        sold_30d=4,
        last_sale=date(2026, 12, 20),
        is_burn_off=False,
        price_to_win=None,
        fees=FEES,
    )
    return replace(base, **changes)


def _offer(price: int | str, rebate: int | str = 0, **changes: Any) -> Offer:
    offer = Offer("MLB1", "SMART", f"P-{price}", "Campanha", Decimal(price), Decimal(rebate))
    return replace(offer, **changes)


def _active(price: int, promo_type: str = "SELLER_CAMPAIGN") -> ActivePromo:
    return ActivePromo("MLB1", promo_type, "C-1", "Dezembro", Decimal(price))


def _row(listing: Listing, *offers: Offer, rules: MarginRules = RULES, **kw: Any) -> BoardRow:
    [row] = build_board([(listing, list(offers))], rules, now=NOW, **kw)
    return row


def _price(row: BoardRow) -> Decimal | None:
    return row.proposal.result.price if row.proposal and row.proposal.result else None


@pytest.mark.parametrize(
    "rules", [MarginRules(), MarginRules(Decimal(10)), replace(RULES, min_margin_pct=None)]
)
def test_nothing_is_proposed_until_both_locks_are_set(rules: MarginRules) -> None:
    row = _row(_listing(full_price=Decimal(60)), _offer(50), rules=rules)
    assert (row.limits, row.proposal, row.is_outside) == (None, None, False)


def test_takes_the_lowest_price_within_the_usual_discount() -> None:
    assert _price(_row(_listing(), _offer(90), _offer(72), _offer(66))) == Decimal(72)


@pytest.mark.parametrize(
    "changes",
    [
        {"catalog_status": "competing"},
        {"last_sale": date(2026, 11, 1)},
        {"is_burn_off": True},
    ],
    ids=["losing the catalog", "idle", "burn-off"],
)
def test_goes_to_the_maximum_only_when_the_listing_needs_it(changes: dict[str, Any]) -> None:
    offers = (_offer(72), _offer(66))
    assert _price(_row(_listing(**changes), *offers)) == Decimal(66)
    off = replace(RULES, dispute_enabled=False, idle_enabled=False, burn_off_enabled=False)
    assert _price(_row(_listing(**changes), *offers, rules=off)) == Decimal(72)


def test_never_goes_past_the_maximum() -> None:
    assert _row(_listing(is_burn_off=True), _offer(60)).proposal is None


def test_deeper_discount_is_taken_when_ml_pays_for_it() -> None:
    # 60 leaves 2.10 on its own; at 30% off the listing leaves 9.95.
    assert _row(_listing(), _offer(60, 7)).proposal is None
    assert _price(_row(_listing(), _offer(72), _offer(60, 8))) == Decimal(60)


def test_deeper_discount_nobody_pays_for_is_refused_whatever_the_margin_says() -> None:
    free = replace(FEES, freight_bands=[{"min": 0, "max": 60, "cost": 0}, *FEES.freight_bands])
    cheap = _listing(fees=replace(free, base_cost=Decimal(1)))
    assert _row(cheap, _offer(40)).proposal is None


def test_margin_lock_holds_even_for_a_small_discount() -> None:
    thin = _listing(fees=replace(FEES, base_cost=Decimal(60)))
    assert _row(thin, _offer(85)).proposal is None


def test_limits_of_the_listing_replace_the_general_ones() -> None:
    own = {"MLB1": Limits(Decimal(10), Decimal(10), Decimal(20), is_own=True)}
    row = _row(_listing(), _offer(90), _offer(72), own_limits=own)
    assert _price(row) == Decimal(90)
    assert row.limits is not None and row.limits.is_own


def test_burn_off_has_its_own_limits() -> None:
    rules = replace(RULES, burn_off_discount_pct=Decimal(40), burn_off_max_discount_pct=Decimal(40))
    assert _price(_row(_listing(is_burn_off=True), _offer(68), rules=rules)) == Decimal(68)
    limits = rules.limits_for(is_burn_off=True)
    assert limits == Limits(Decimal(40), Decimal(40), Decimal(5))


@pytest.mark.parametrize(
    ("listing", "offer"),
    [
        (_listing(stock=2), _offer(80)),
        (_listing(active=(_active(75),)), _offer(80)),
        (_listing(), _offer(80, promo_type="LIGHTNING")),
        (_listing(), _offer(80, promo_type="PRICE_DISCOUNT")),
    ],
    ids=["low stock", "already cheaper", "flash deal", "own discount"],
)
def test_offers_that_are_never_proposed(listing: Listing, offer: Offer) -> None:
    assert _row(listing, offer).proposal is None


def test_a_campaign_that_already_started_beats_a_cheaper_future_one() -> None:
    later = _offer(71, starts_at=NOW + timedelta(days=7))
    assert _price(_row(_listing(), _offer(80), later)) == Decimal(80)
    assert _price(_row(_listing(), later)) == Decimal(71)


def test_thin_margin_is_outside_and_our_campaign_is_raised_to_the_minimum() -> None:
    row = _row(_listing(active=(_active(62),)))
    assert row.is_outside and row.proposal and row.proposal.result
    assert (row.proposal.kind, row.proposal.action) == (Kind.FIX, Action.RAISE_PROMO)
    assert Decimal(10) <= row.proposal.result.pct < Decimal("10.1")


def test_too_deep_a_discount_is_outside_even_with_margin() -> None:
    rich = _listing(fees=replace(FEES, base_cost=Decimal(5)), active=(_active(50),))
    row = _row(rich)
    assert row.is_outside
    assert _price(row) == Decimal(65)


def test_outside_a_campaign_priced_by_ml_is_left() -> None:
    row = _row(_listing(active=(_active(62, "SMART"),)))
    assert row.proposal and row.proposal.action == Action.LEAVE
    assert _price(row) == Decimal(100)


def test_outside_with_no_promotion_only_the_listing_price_helps() -> None:
    row = _row(_listing(full_price=Decimal(60)))
    assert row.proposal and row.proposal.action == Action.RAISE_LIST_PRICE


def test_an_offer_within_the_rules_is_the_way_back_inside() -> None:
    row = _row(_listing(active=(_active(65),)), _offer(64, 8))
    assert row.is_outside and row.proposal and row.proposal.kind == Kind.ENTER


def test_dismissal_hides_only_its_kind() -> None:
    enter, fix = frozenset({("MLB1", "enter")}), frozenset({("MLB1", "fix")})
    assert _row(_listing(), _offer(80), dismissed=enter).proposal is None
    assert _row(_listing(), _offer(80), dismissed=fix).proposal is not None
    outside = _listing(active=(_active(62),))
    assert not _row(outside, dismissed=fix).is_outside


def test_counts_and_order() -> None:
    rows = build_board(
        [
            (_listing(), [_offer(80)]),
            (_listing(sold_30d=50), []),
            (_listing(active=(_active(62),)), []),
        ],
        RULES,
        now=NOW,
    )
    assert counts(rows) == {"to_approve": 1, "outside": 1, "listings": 3}
    assert rows[0].listing.sold_30d == 50


def test_discount_is_counted_in_whole_points() -> None:
    assert [discount_pct(Decimal(p), Decimal(100)) for p in ("69.70", "69.40")] == [30, 31]


def test_serialized_row_has_every_promotion_once() -> None:
    chosen, other = _offer(72, 3), _offer(90)
    own = _offer(95, promo_type="PRICE_DISCOUNT", promo_id=None)
    listing = _listing(active=(_active(80),))
    dates = {"starts_at": NOW + timedelta(days=3), "ends_at": NOW + timedelta(days=9)}
    scheduled = {"MLB1": [_offer(78, **dates)]}
    body = serialize_row(_row(listing, chosen, other, own, scheduled=scheduled))
    assert [p["line"]["price"] for p in body["active"]] == [Decimal(80)]
    assert body["proposal"]["promo"]["id"] == "P-72"
    assert [o["promo"]["id"] for o in body["offers"]] == ["P-90"]
    assert [s["promo"]["id"] for s in body["scheduled"]] == ["P-78"]
    assert {k: body["scheduled"][0]["promo"][k] for k in dates} == dates
    line = body["proposal"]["line"]
    spent = sum(line[k] for k in ("cost", "freight", "commission", "tax", "ads"))
    assert line["margin"] == line["price"] + line["rebate"] - spent
    assert line["discount_pct"] == 28


def test_own_campaign_starts_at_midnight_in_brasilia() -> None:
    start = datetime(2027, 1, 1, tzinfo=UTC)
    own = _offer(90, promo_type="SELLER_CAMPAIGN", starts_at=start)
    deal = _offer(92, promo_type="DEAL", starts_at=start)
    offers = serialize_row(_row(_listing(), scheduled={"MLB1": [own, deal]}))["scheduled"]
    assert offers[0]["promo"]["starts_at"].isoformat() == "2027-01-01T00:00:00-03:00"
    assert offers[1]["promo"]["starts_at"] == start


@pytest.mark.parametrize(("discount", "deepest"), [("36", "35"), ("4", "35"), ("30", "81")])
def test_inconsistent_discounts_are_rejected(discount: str, deepest: str) -> None:
    pair = {"discount_pct": discount, "max_discount_pct": deepest}
    with pytest.raises(ValidationError):
        PromoRulesIn(min_margin_pct="10", burn_off_min_margin_pct=None, **pair)
    with pytest.raises(ValidationError):
        LimitsIn(**pair, min_margin_pct="10", decided_by="ana")


@pytest.mark.parametrize(
    ("action", "ml_status", "seen_after", "is_latest", "age", "expected"),
    [
        ("enroll_offer", "started", 0.1, True, 1, "confirmed"),
        ("enroll_offer", "pending", 5, True, 9, "confirmed"),
        ("enroll_offer", "candidate", 0.5, True, 1, "checking"),
        ("enroll_offer", "candidate", 3, True, 4, "missing"),
        ("enroll_offer", "candidate", -1, True, 1, "checking"),
        ("enroll_offer", None, None, True, 1, "checking"),
        ("enroll_offer", None, None, True, 90, None),
        ("enroll_offer", "candidate", 3, False, 4, None),
        ("exit_promotion", "candidate", 0.1, True, 1, "confirmed"),
        ("exit_promotion", "started", 3, True, 4, "missing"),
        ("resubscribe_scheduled", "started", 3, True, 4, None),
    ],
)
def test_confirmation_is_what_ml_shows_not_what_it_answered(
    action: str,
    ml_status: str | None,
    seen_after: float | None,
    is_latest: bool,
    age: float,
    expected: str | None,
) -> None:
    at = NOW - timedelta(hours=age)
    seen_at = None if seen_after is None else at + timedelta(hours=seen_after)
    found = confirmation(
        action=action, at=at, ml_status=ml_status, seen_at=seen_at, is_latest=is_latest, now=NOW
    )
    assert found == expected
