"""Minimum margin configured by the user: checked before anything is sent to ML."""

from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import ValidationError

from tiny_mirror.api.routers import ml_promotions as router
from tiny_mirror.api.routers.ml_promo_rules import MarginRulesIn
from tiny_mirror.exceptions import PromoMarginError
from tiny_mirror.services import promo_margin_service as module
from tiny_mirror.services.cap_recompute_service import calc_cap_for_snapshot
from tiny_mirror.services.promo_margin_service import MarginRules, PromoMargin, ensure_min_margin

pytestmark = pytest.mark.unit

RULES = MarginRules(Decimal("10"), Decimal("-5"))


@pytest.mark.parametrize(
    ("rules", "status", "minimum"),
    [
        (MarginRules(), "queima", None),
        (RULES, "normal", "10"),
        (RULES, "analise", "10"),
        (RULES, None, "10"),
        (RULES, "queima", "-5"),
        (MarginRules(Decimal("10"), Decimal("0")), "queima", "0"),
        (MarginRules(Decimal("10")), "queima", "10"),
    ],
)
def test_minimum_follows_the_product_situation(
    rules: MarginRules, status: str | None, minimum: str | None
) -> None:
    assert rules.minimum_for(status) == (None if minimum is None else Decimal(minimum))


def _configure(
    monkeypatch: pytest.MonkeyPatch, *, rules: MarginRules, status: str, pct: str | None
) -> Any:
    margin = PromoMargin(Decimal("49.9"), Decimal("1"), Decimal(pct)) if pct else None
    monkeypatch.setattr(module, "load_margin_rules", AsyncMock(return_value=rules))
    monkeypatch.setattr(module, "promo_margin", AsyncMock(return_value=margin))
    return MagicMock(scalar=AsyncMock(return_value=status), get=AsyncMock(return_value=None))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("rules", "status", "pct"),
    [
        (RULES, "normal", "10"),
        (RULES, "queima", "-5"),
        (MarginRules(), "normal", "-40"),
        (MarginRules(), "normal", None),
    ],
)
async def test_promotion_within_the_rule_passes(
    monkeypatch: pytest.MonkeyPatch, rules: MarginRules, status: str, pct: str | None
) -> None:
    session = _configure(monkeypatch, rules=rules, status=status, pct=pct)
    await ensure_min_margin(session, mlb_id="MLB1", promo_type="DEAL")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "pct", "message"),
    [
        ("normal", "9.99", "A R$ 49,90, a margem de MLB1 fica em 9,99%, abaixo do mínimo de 10%."),
        ("queima", "-5.5", "abaixo do mínimo de queima de -5%."),
        ("normal", None, "falta custo, tarifa ou preço"),
    ],
)
async def test_promotion_outside_the_rule_is_refused_unless_confirmed(
    monkeypatch: pytest.MonkeyPatch, status: str, pct: str | None, message: str
) -> None:
    session = _configure(monkeypatch, rules=RULES, status=status, pct=pct)
    with pytest.raises(PromoMarginError) as error:
        await ensure_min_margin(session, mlb_id="MLB1", promo_type="DEAL")
    assert message in error.value.message
    await ensure_min_margin(session, mlb_id="MLB1", promo_type="DEAL", is_confirmed=True)


@pytest.mark.parametrize(
    ("minimum", "burn_off"), [("5", "10"), (None, "0"), ("-1", None), ("91", None)]
)
def test_inconsistent_rules_are_rejected(minimum: str | None, burn_off: str | None) -> None:
    with pytest.raises(ValidationError):
        MarginRulesIn(min_margin_pct=minimum, burn_off_min_margin_pct=burn_off, decided_by="ana")


WRITES: list[tuple[str, Any]] = [
    (
        "create_price_discount_direct",
        router.CreatePriceDiscountIn(mlb_id="MLB1", deal_price=Decimal("10")),
    ),
    (
        "enroll_campaign_item",
        router.EnrollCampaignItemIn(
            mlb_id="MLB1", promotion_id="C-1", promotion_type="DEAL", deal_price=Decimal("10")
        ),
    ),
    (
        "enroll_offer_generic",
        router.EnrollOfferGenericIn(mlb_id="MLB1", promo_type="DEAL", deal_price=Decimal("10")),
    ),
    ("reprice_listing", router.RepriceIn(mlb_id="MLB1", new_price=Decimal("10"))),
    ("activate_smart_endpoint", router.EnrollOfferIn(mlb_id="MLB1")),
    ("modify_promotion_endpoint", router.ModifyPromoIn(mlb_id="MLB1", new_price=Decimal("10"))),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("route", "body"), WRITES)
async def test_every_write_checks_the_margin_before_reaching_ml(
    monkeypatch: pytest.MonkeyPatch, route: str, body: Any
) -> None:
    refusal = PromoMarginError(
        "MLB1", minimum_pct=Decimal(10), margin_pct=None, price=None, is_burn_off=False
    )
    check = AsyncMock(side_effect=refusal)
    monkeypatch.setattr(router, "ensure_min_margin", check)
    listing = MagicMock(status="active", sku="SKU-1", margin_floor_price=None)
    session = MagicMock(get=AsyncMock(return_value=listing))
    service = AsyncMock()
    with pytest.raises(PromoMarginError):
        await getattr(router, route)(body, session, service)
    assert service.mock_calls == []
    assert check.await_args.kwargs["is_confirmed"] is False


@pytest.mark.parametrize(
    ("promo_type", "override", "price"),
    [
        ("DEAL", None, "80"),
        ("DEAL", "75", "75"),
        ("SELLER_COUPON_CAMPAIGN", None, "90"),
    ],
)
def test_decision_price_is_what_the_buyer_pays(
    promo_type: str, override: str | None, price: str
) -> None:
    decision = SimpleNamespace(
        promo_type=promo_type,
        target_price=Decimal("80"),
        list_price=Decimal("100"),
        target_total_pct=Decimal("10"),
    )
    chosen = router._decision_price(decision, Decimal(override) if override else None)
    assert chosen == Decimal(price)


def test_cap_uses_the_configured_minimum() -> None:
    snap = SimpleNamespace(
        mlb_id="MLB1",
        sku="SKU-1",
        base_cost=Decimal("25.72"),
        commission_pct=Decimal("16.5"),
        list_price=Decimal("65.57"),
        freight_bands=[{"min": 0, "max": None, "cost": 6}],
        sheet_discount_pct=Decimal("90"),
        fetch_error=None,
    )
    strict = calc_cap_for_snapshot(snap, min_margin_pct=Decimal("20"))  # type: ignore[arg-type]
    burn_off = calc_cap_for_snapshot(snap, min_margin_pct=Decimal("0"))  # type: ignore[arg-type]
    assert strict.margin_pct_at_floor is not None and strict.margin_pct_at_floor >= 20
    assert burn_off.cap_pct > strict.cap_pct
