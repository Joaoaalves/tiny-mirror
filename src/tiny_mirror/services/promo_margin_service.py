"""Margin of a promotion and the minimum the user configured for it."""

from __future__ import annotations

from dataclasses import dataclass, fields
from decimal import Decimal
from typing import Any

import structlog
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.exceptions import PromoMarginError
from tiny_mirror.infrastructure.orm.models import (
    MLCostsSnapshotORM,
    MLFlexFeeCalibrationORM,
    MLListingORM,
    MLPromoListingLimitsORM,
    MLPromoMarginRulesORM,
)
from tiny_mirror.services.ads_cost_service import ads_cost_per_sale
from tiny_mirror.services.pricing_service import apply_flex_calibration, margin_at_price

logger = structlog.get_logger(__name__)

BURN_OFF_STATUS = "queima"


@dataclass(frozen=True)
class Limits:
    """How deep the discount goes, how deep it may go, and what must be left of the sale."""

    discount_pct: Decimal
    max_discount_pct: Decimal
    min_margin_pct: Decimal
    is_own: bool = False


@dataclass(frozen=True)
class MarginRules:
    min_margin_pct: Decimal | None = None
    burn_off_min_margin_pct: Decimal | None = None
    dispute_enabled: bool = True
    idle_enabled: bool = True
    idle_days: int = 30
    burn_off_enabled: bool = True
    min_stock: int = 3
    discount_pct: Decimal | None = None
    max_discount_pct: Decimal | None = None
    burn_off_discount_pct: Decimal | None = None
    burn_off_max_discount_pct: Decimal | None = None

    @property
    def are_complete(self) -> bool:
        return None not in (self.min_margin_pct, self.discount_pct, self.max_discount_pct)

    def limits_for(self, *, is_burn_off: bool) -> Limits | None:
        """``None`` until the user sets the discount and the margin."""
        minimum = self.minimum_for(BURN_OFF_STATUS if is_burn_off else None)
        discount, deepest = self.discount_pct, self.max_discount_pct
        if is_burn_off:
            discount = _first(self.burn_off_discount_pct, discount)
            deepest = _first(self.burn_off_max_discount_pct, deepest)
        if minimum is None or discount is None or deepest is None:
            return None
        return Limits(discount, max(discount, deepest), minimum)

    def minimum_for(self, manual_status: str | None) -> Decimal | None:
        if manual_status == BURN_OFF_STATUS and self.burn_off_min_margin_pct is not None:
            return self.burn_off_min_margin_pct
        return self.min_margin_pct


def _first(*values: Decimal | None) -> Decimal | None:
    return next((v for v in values if v is not None), None)


@dataclass(frozen=True)
class PromoMargin:
    price: Decimal
    value: Decimal
    pct: Decimal


@dataclass(frozen=True)
class OfferTerms:
    """``price`` is what ML asks for; ``rebate`` is the part of the discount it pays."""

    price: Decimal | None = None
    rebate: Decimal = Decimal(0)


async def load_margin_rules(session: AsyncSession) -> MarginRules:
    row = await latest_margin_rules(session)
    if row is None:
        return MarginRules()
    return MarginRules(**{f.name: getattr(row, f.name) for f in fields(MarginRules)})


async def latest_margin_rules(session: AsyncSession) -> MLPromoMarginRulesORM | None:
    row: MLPromoMarginRulesORM | None = await session.scalar(
        select(MLPromoMarginRulesORM).order_by(MLPromoMarginRulesORM.id.desc()).limit(1)
    )
    return row


async def effective_fees(session: AsyncSession, mlb_id: str, snap: Any) -> tuple[Any, Any, Any]:
    """``(commission_pct, freight_bands, commission_bands)`` for the margin math, with
    the listing's fee calibration applied when there is one. The rules live in
    ``apply_flex_calibration``; an unknown logistic type keeps the snapshot values."""
    base_comm = snap.commission_pct if snap is not None else None
    base_bands = snap.freight_bands if snap is not None else None

    logistic_type = (
        await session.execute(
            select(MLListingORM.logistic_type).where(MLListingORM.mlb_id == mlb_id)
        )
    ).scalar_one_or_none()
    if logistic_type is None:
        return base_comm, base_bands, None

    calib = await session.get(MLFlexFeeCalibrationORM, mlb_id)
    return apply_flex_calibration(logistic_type, base_comm, base_bands, calib)


# Same precedence as the offers list on screen: a fresh panel row beats the API,
# whose suggestions for candidates are often stale.
_OFFER_TERMS_SQL = text(
    """
    WITH offer AS (
        SELECT promotion_id, original_price, meli_percentage,
               COALESCE(NULLIF(price, 0), NULLIF(suggested_price, 0), NULLIF(min_price, 0)) price
          FROM ml_promotions
         WHERE mlb_id = :mlb_id AND promotion_type = :promo_type AND status <> 'finished'
           AND (CAST(:promo_id AS text) IS NULL OR promotion_id = :promo_id)
         ORDER BY status = 'candidate' DESC
         LIMIT 1
    ), panel AS (
        SELECT p.final_price, p.meli_reduction
          FROM ml_panel_promos p
          JOIN ml_listings l ON l.mlb_id = :mlb_id
         WHERE (p.mlb_id = l.mlb_id OR (
                   jsonb_typeof(l.linked_mlb_ids) = 'array'
                   AND l.linked_mlb_ids @> to_jsonb(p.mlb_id::text)))
           AND p.promo_id = COALESCE(:promo_id, (SELECT promotion_id FROM offer))
           AND NOT p.is_coupon AND p.final_price > 0
           AND p.scraped_at > now() - interval '24 hours'
         ORDER BY p.mlb_id = l.mlb_id DESC
         LIMIT 1
    )
    SELECT COALESCE(panel.final_price, offer.price) price,
           COALESCE(panel.meli_reduction,
                    offer.original_price * offer.meli_percentage / 100, 0) rebate
      FROM (SELECT 1) one LEFT JOIN offer ON true LEFT JOIN panel ON true
    """
)


async def offer_terms(
    session: AsyncSession, mlb_id: str, promo_type: str, promo_id: str | None
) -> OfferTerms:
    row = (
        await session.execute(
            _OFFER_TERMS_SQL,
            {"mlb_id": mlb_id, "promo_type": promo_type.upper(), "promo_id": promo_id},
        )
    ).one()
    return OfferTerms(price=row.price, rebate=Decimal(row.rebate))


async def promo_margin(
    session: AsyncSession,
    *,
    mlb_id: str,
    promo_type: str,
    promo_id: str | None = None,
    price: Decimal | None = None,
) -> PromoMargin | None:
    """Margin of the listing in this promotion. Without ``price``, uses the one ML set
    for the offer. ``None`` when the cost, the fees or the price are unknown."""
    snap = await session.get(MLCostsSnapshotORM, mlb_id)
    if snap is None or not snap.base_cost:
        return None
    commission_pct, freight_bands, commission_bands = await effective_fees(session, mlb_id, snap)
    if commission_pct is None or not freight_bands:
        return None
    terms = await offer_terms(session, mlb_id, promo_type, promo_id)
    sale_price = price or terms.price
    if not sale_price:
        return None
    breakdown = margin_at_price(
        price=sale_price,
        base_cost=snap.base_cost,
        commission_pct=commission_pct,
        freight_bands=freight_bands,
        commission_bands=commission_bands,
        ads_cost=(await ads_cost_per_sale(session, [mlb_id])).get(mlb_id, 0),
    )
    value = (breakdown.margin_value + terms.rebate).quantize(Decimal("0.01"))
    pct = (value / sale_price * 100).quantize(Decimal("0.01"))
    return PromoMargin(price=sale_price, value=value, pct=pct)


async def ensure_min_margin(
    session: AsyncSession,
    *,
    mlb_id: str,
    promo_type: str,
    promo_id: str | None = None,
    price: Decimal | None = None,
    is_confirmed: bool = False,
) -> None:
    """Raises ``PromoMarginError`` when the promotion falls below the configured minimum,
    or when its margin cannot be known. ``is_confirmed`` is the user accepting that."""
    if is_confirmed:
        return
    rules = await load_margin_rules(session)
    manual_status = await session.scalar(
        text(
            "SELECT p.manual_status FROM ml_listings l JOIN products p ON p.sku = l.sku "
            "WHERE l.mlb_id = :mlb_id AND p.situation IN ('A', 'I') LIMIT 1"
        ),
        {"mlb_id": mlb_id},
    )
    own = await session.get(MLPromoListingLimitsORM, mlb_id)
    minimum = own.min_margin_pct if own else rules.minimum_for(manual_status)
    if minimum is None:
        return
    margin = await promo_margin(
        session, mlb_id=mlb_id, promo_type=promo_type, promo_id=promo_id, price=price
    )
    if margin is not None and margin.pct >= minimum:
        return
    error = PromoMarginError(
        mlb_id,
        minimum_pct=minimum,
        margin_pct=margin.pct if margin else None,
        price=margin.price if margin else price,
        is_burn_off=own is None and manual_status == BURN_OFF_STATUS,
    )
    logger.info("promo.margin_refused", details=error.details)
    raise error
