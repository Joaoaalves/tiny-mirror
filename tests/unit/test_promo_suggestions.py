"""Which promotions the rules recommend, and which ones wait for the user."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest

from tiny_mirror.services.promo_margin_service import MarginRules
from tiny_mirror.services.promo_suggestion_service import (
    Action,
    ActivePromo,
    Fees,
    Listing,
    Offer,
    Reason,
    Suggestion,
    Suggestions,
    serialize,
    serialize_active,
    suggest_all,
)

pytestmark = pytest.mark.unit

NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)
RULES = MarginRules(Decimal(10), Decimal(5))
# At R$ 100: cost 50 + commission 10 + tax 11.50 + freight 5 = 23.5% margin.
FEES = Fees(Decimal(50), Decimal(10), [{"min": 0, "max": None, "cost": 5}])


def _listing(**changes: Any) -> Listing:
    base = Listing(
        mlb_id="MLB1",
        sku="SKU",
        title="Lousa",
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


def _smart(price: int | str, rebate: int = 0, **changes: Any) -> Offer:
    offer = Offer("MLB1", "SMART", f"P-{price}", "Campanha", Decimal(price), Decimal(rebate))
    return replace(offer, **changes)


def _individual(minimum: int = 20, maximum: int = 95) -> Offer:
    return Offer(
        "MLB1",
        "PRICE_DISCOUNT",
        None,
        None,
        Decimal(maximum),
        min_price=Decimal(minimum),
        max_price=Decimal(maximum),
    )


def _campaign(price: int, promo_type: str = "SELLER_CAMPAIGN") -> ActivePromo:
    return ActivePromo("MLB1", promo_type, "C-1", "Dezembro", Decimal(price))


def _run(listing: Listing, *offers: Offer, rules: MarginRules = RULES, **kw: Any) -> Suggestions:
    return suggest_all([(listing, list(offers))], rules, now=NOW, **kw)


def _recommended(listing: Listing, *offers: Offer, rules: MarginRules = RULES) -> Suggestion:
    found = _run(listing, *offers, rules=rules)
    assert not found.decisions
    [suggestion] = found.recommended
    return suggestion


def _decision(listing: Listing, *offers: Offer) -> Suggestion:
    found = _run(listing, *offers)
    assert not found.recommended
    [suggestion] = found.decisions
    return suggestion


def test_nothing_is_suggested_before_the_user_sets_a_minimum() -> None:
    found = _run(_listing(price_to_win=Decimal(90)), _smart(88), rules=MarginRules())
    assert found == Suggestions()


def test_dispute_takes_the_winning_offer_that_leaves_more_money() -> None:
    suggestion = _recommended(
        _listing(price_to_win=Decimal(90)), _smart(95), _smart(88, 4), _smart(89)
    )
    assert suggestion.reason == Reason.DISPUTE
    assert suggestion.promo and suggestion.promo.promo_id == "P-88"
    assert suggestion.options == 2
    assert suggestion.wins_dispute


def test_own_discount_goes_only_down_to_the_winning_price() -> None:
    suggestion = _recommended(_listing(price_to_win=Decimal("90.50")), _individual())
    assert suggestion.result and suggestion.result.price == Decimal("90.50")


def test_own_discount_respects_the_lowest_price_ml_accepts() -> None:
    assert _run(_listing(price_to_win=Decimal(90)), _individual(minimum=91)) == Suggestions()


def test_listing_already_at_the_winning_price_is_left_alone() -> None:
    listing = _listing(price_to_win=Decimal(90), active=(_campaign(89),))
    assert _run(listing, _smart(85)) == Suggestions()


def test_winning_below_the_minimum_waits_for_the_user() -> None:
    suggestion = _decision(_listing(price_to_win=Decimal(80)), _smart(75))
    assert suggestion.reason == Reason.BELOW_MINIMUM
    assert suggestion.result and Decimal(0) < suggestion.result.pct < Decimal(10)


def test_winning_at_a_loss_is_only_counted() -> None:
    found = _run(_listing(price_to_win=Decimal(60)), _smart(60))
    assert found == Suggestions(disputes_at_a_loss=1)


def test_burn_off_uses_its_own_minimum_and_the_lowest_price() -> None:
    suggestion = _recommended(_listing(is_burn_off=True), _smart(90), _smart(76), _smart(70))
    assert suggestion.reason == Reason.BURN_OFF
    assert suggestion.result and suggestion.result.price == Decimal(76)


def test_idle_stock_enters_the_campaign_that_leaves_more_money() -> None:
    idle = _listing(last_sale=date(2026, 11, 1), sold_30d=0)
    suggestion = _recommended(idle, _smart(90), _smart(85), _individual())
    assert suggestion.reason == Reason.IDLE
    assert suggestion.result and suggestion.result.price == Decimal(90)


@pytest.mark.parametrize("last_sale", [date(2026, 11, 28), None])
def test_recent_or_unknown_last_sale_is_not_idle(last_sale: date | None) -> None:
    assert _run(_listing(last_sale=last_sale, sold_30d=0), _smart(90)) == Suggestions()


@pytest.mark.parametrize(
    ("changes", "offer", "rules"),
    [
        ({"price_to_win": Decimal(90)}, _smart(88), replace(RULES, dispute_enabled=False)),
        ({"last_sale": date(2026, 10, 1)}, _smart(90), replace(RULES, idle_enabled=False)),
        ({"is_burn_off": True}, _smart(90), replace(RULES, burn_off_enabled=False)),
        ({"price_to_win": Decimal(90), "stock": 2}, _smart(88), RULES),
        (
            {"price_to_win": Decimal(90)},
            _smart(88, starts_at=datetime(2027, 1, 5, tzinfo=UTC)),
            RULES,
        ),
        ({"price_to_win": Decimal(90)}, _smart(88, promo_type="LIGHTNING"), RULES),
    ],
    ids=["dispute off", "idle off", "burn-off off", "low stock", "not started", "flash deal"],
)
def test_rules_keep_a_promotion_out(
    changes: dict[str, Any], offer: Offer, rules: MarginRules
) -> None:
    assert _run(_listing(**changes), offer, rules=rules) == Suggestions()


def test_loss_raises_our_campaign_only_up_to_the_minimum() -> None:
    suggestion = _decision(_listing(active=(_campaign(65),)))
    assert (suggestion.reason, suggestion.action) == (Reason.LOSS, Action.RAISE_PROMO)
    assert suggestion.result and Decimal(10) <= suggestion.result.pct < Decimal("10.1")


def test_loss_leaves_a_campaign_priced_by_ml() -> None:
    suggestion = _decision(_listing(active=(_campaign(65, "SMART"),)))
    assert suggestion.action == Action.LEAVE
    assert suggestion.result and suggestion.result.price == Decimal(100)


def test_loss_at_the_full_price_needs_a_new_list_price() -> None:
    suggestion = _decision(_listing(full_price=Decimal(65)))
    assert suggestion.action == Action.RAISE_LIST_PRICE
    assert suggestion.result and suggestion.result.price > Decimal(65)


def test_loss_without_sales_is_not_shown() -> None:
    assert _run(_listing(full_price=Decimal(65), sold_30d=0)) == Suggestions()


def test_dismissed_suggestion_is_hidden_only_for_its_reason() -> None:
    listing = _listing(price_to_win=Decimal(90))
    hidden = _run(listing, _smart(88), dismissed=frozenset({("MLB1", "dispute")}))
    assert (hidden.recommended, hidden.dismissed) == ([], 1)
    kept = _run(listing, _smart(88), dismissed=frozenset({("MLB1", "idle")}))
    assert len(kept.recommended) == 1


def test_best_sellers_come_first() -> None:
    slow, fast = _listing(price_to_win=Decimal(90)), _listing(price_to_win=Decimal(90), sold_30d=50)
    found = suggest_all([(slow, [_smart(88)]), (fast, [_smart(88)])], RULES, now=NOW)
    assert [s.listing.sold_30d for s in found.recommended] == [50, 4]


def test_serialized_amounts_add_up_to_what_is_left() -> None:
    body = serialize(_recommended(_listing(price_to_win=Decimal(90)), _smart(88, 4)))
    r = body["result"]
    left = r["price"] + r["rebate"] - r["cost"] - r["freight"] - r["commission"] - r["tax"]
    assert r["margin"] == left
    assert body["promo"] == {"type": "SMART", "id": "P-88", "name": "Campanha"}
    assert body["current"]["price"] == Decimal(100)


def test_active_promotions_show_the_one_that_sets_the_price_first() -> None:
    rows = serialize_active(_listing(active=(_campaign(95), _campaign(90, "SMART"))))
    assert [(r["promo"]["type"], r["sets_the_price"]) for r in rows] == [
        ("SMART", True),
        ("SELLER_CAMPAIGN", False),
    ]
    assert rows[0]["result"]["price"] == Decimal(90)


def test_ads_spend_per_sale_comes_out_of_every_margin() -> None:
    with_ads = replace(FEES, ads_cost=Decimal("4.29"))
    assert FEES.at(Decimal(100)).value - with_ads.at(Decimal(100)).value == Decimal("4.29")

    [suggestion] = suggest_all(
        [(_listing(price_to_win=Decimal(90), fees=with_ads), [_smart(88)])], RULES, now=NOW
    ).recommended
    assert serialize(suggestion)["result"]["ads"] == Decimal("4.29")


def test_ads_can_push_a_promotion_below_the_minimum() -> None:
    def reasons(ads: int) -> tuple[int, int]:
        fees = replace(FEES, ads_cost=Decimal(ads))
        found = suggest_all(
            [(_listing(price_to_win=Decimal(90), fees=fees), [_smart(88)])], RULES, now=NOW
        )
        return len(found.recommended), len(found.decisions)

    assert reasons(0) == (1, 0)
    assert reasons(9) == (0, 1)


def test_price_that_reaches_the_minimum_also_pays_for_the_ads() -> None:
    priced = replace(FEES, ads_cost=Decimal(6)).cheapest_with(Decimal(10))
    assert priced is not None
    without_ads = FEES.cheapest_with(Decimal(10))
    assert without_ads is not None
    assert priced.price > without_ads.price
    assert Decimal(10) <= priced.pct < Decimal("10.1")


def test_rows_carry_the_catalog_and_the_visits() -> None:
    [row] = serialize_active(
        _listing(
            active=(_campaign(95),),
            is_catalog=True,
            catalog_status="winning",
            winner_price=Decimal(95),
            visits_30d=120,
        )
    )
    assert (row["is_catalog"], row["catalog_status"]) == (True, "winning")
    assert (row["winner_price"], row["visits_30d"]) == (Decimal(95), 120)
