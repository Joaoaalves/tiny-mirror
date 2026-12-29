"""Promotions worth entering today. Reading only: applying uses the existing write routes."""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal

import structlog
from fastapi import APIRouter, Depends, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import delete, func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.dependencies import db_session
from tiny_mirror.api.routers.ml_promo_rules import PromoRulesIn
from tiny_mirror.api.routers.ml_promotions import DecisionOut, list_available_promotions
from tiny_mirror.infrastructure.orm.models import (
    MLCostsSnapshotORM,
    MLFlexFeeCalibrationORM,
    MLPromoSuggestionDismissalORM,
)
from tiny_mirror.services.ads_cost_service import ads_cost_per_sale
from tiny_mirror.services.pricing_service import apply_flex_calibration
from tiny_mirror.services.promo_margin_service import BURN_OFF_STATUS, load_margin_rules
from tiny_mirror.services.promo_suggestion_service import (
    INDIVIDUAL_DISCOUNT,
    ActivePromo,
    Fees,
    Listing,
    Offer,
    Suggestions,
    serialize,
    suggest_all,
)

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/suggestions")

DISMISSED_FOR = timedelta(days=30)

# The catalog is read daily; an old reading says nothing about today's dispute.
_LISTINGS_SQL = text(
    """
    SELECT l.mlb_id, l.sku, l.title, l.thumbnail, l.permalink, l.price, l.logistic_type,
           l.linked_mlb_ids, COALESCE(l.available_quantity, 0) stock,
           COALESCE(c.catalog_listing, false) is_catalog,
           fresh.status catalog_status, fresh.winner_price,
           CASE WHEN fresh.status IN ('competing', 'losing') THEN fresh.price_to_win
           END price_to_win,
           (SELECT p.manual_status FROM products p
             WHERE p.sku = l.sku AND p.situation IN ('A', 'I') LIMIT 1) manual_status
      FROM ml_listings l
      LEFT JOIN ml_catalog_status c ON c.mlb_id = l.mlb_id
      LEFT JOIN ml_catalog_status fresh ON fresh.mlb_id = l.mlb_id AND fresh.catalog_listing
           AND fresh.fetched_at > now() - interval '48 hours'
     WHERE l.status = 'active' AND l.price > 0
    """
)
_SALES_SQL = text(
    """
    SELECT mlb_id, max(sale_date) last_sale,
           COALESCE(sum(qty) FILTER (WHERE sale_date > CURRENT_DATE - 30), 0)::int sold_30d
      FROM ml_sales_daily WHERE qty > 0 GROUP BY mlb_id
    """
)
_VISITS_SQL = text(
    """
    SELECT mlb_id, sum(visits)::int visits FROM ml_item_visits_daily
     WHERE visit_date > CURRENT_DATE - 30 GROUP BY mlb_id
    """
)
_ACTIVE_SQL = text(
    """
    SELECT mlb_id, promotion_type, promotion_id, name, price, start_date, finish_date,
           COALESCE(original_price * meli_percentage / 100, 0) rebate
      FROM ml_promotions
     WHERE status = 'started' AND price > 0 AND promotion_type <> 'BANK'
       AND (finish_date IS NULL OR finish_date > now())
    """
)
_INDIVIDUAL_SQL = text(
    """
    SELECT mlb_id, min_price, max_price FROM ml_promotions
     WHERE promotion_type = 'PRICE_DISCOUNT' AND status = 'candidate' AND max_price > 0
    """
)


async def load_listings(session: AsyncSession) -> list[tuple[Listing, list[Offer]]]:
    rows = {r.mlb_id: r for r in (await session.execute(_LISTINGS_SQL)).all()}
    sales = {r.mlb_id: r for r in (await session.execute(_SALES_SQL)).all()}
    visits = {r.mlb_id: r.visits for r in (await session.execute(_VISITS_SQL)).all()}
    snapshots = {s.mlb_id: s for s in await session.scalars(select(MLCostsSnapshotORM))}
    calibrations = {c.mlb_id: c for c in await session.scalars(select(MLFlexFeeCalibrationORM))}

    ads = await ads_cost_per_sale(session)

    active: dict[str, list[ActivePromo]] = defaultdict(list)
    for r in (await session.execute(_ACTIVE_SQL)).all():
        active[r.mlb_id].append(
            ActivePromo(
                r.mlb_id,
                r.promotion_type,
                r.promotion_id,
                r.name,
                r.price,
                Decimal(r.rebate),
                r.finish_date,
                r.start_date,
            )
        )
    offers: dict[str, list[Offer]] = defaultdict(list)
    for d in await list_available_promotions(session):
        if d.target_price and d.decision_kind != "panel_only":
            offers[d.mlb_id].append(_offer(d))
    for r in (await session.execute(_INDIVIDUAL_SQL)).all():
        offers[r.mlb_id].append(
            Offer(
                r.mlb_id,
                INDIVIDUAL_DISCOUNT,
                None,
                None,
                price=r.max_price,
                min_price=r.min_price,
                max_price=r.max_price,
            )
        )

    out = []
    for row in rows.values():
        twins = [t for t in row.linked_mlb_ids or [] if t in rows]
        # A catalog listing and its twin share price and campaigns: one line for both.
        if not row.is_catalog and any(rows[t].is_catalog for t in twins):
            continue
        snapshot = snapshots.get(row.mlb_id)
        if snapshot is None or not snapshot.base_cost:
            continue
        commission_pct, freight_bands, commission_bands = apply_flex_calibration(
            row.logistic_type,
            snapshot.commission_pct,
            snapshot.freight_bands,
            calibrations.get(row.mlb_id),
        )
        if commission_pct is None or not freight_bands:
            continue
        family = (row.mlb_id, *twins)
        sold = [sales[m] for m in family if m in sales]
        seen = [visits[m] for m in family if m in visits]
        out.append(
            (
                Listing(
                    mlb_id=row.mlb_id,
                    sku=row.sku,
                    title=row.title,
                    thumbnail=row.thumbnail,
                    permalink=row.permalink,
                    full_price=row.price,
                    stock=row.stock,
                    sold_30d=sum(s.sold_30d for s in sold),
                    last_sale=max((s.last_sale for s in sold), default=None),
                    is_burn_off=row.manual_status == BURN_OFF_STATUS,
                    price_to_win=row.price_to_win,
                    is_catalog=row.is_catalog,
                    catalog_status=row.catalog_status,
                    winner_price=row.winner_price,
                    visits_30d=sum(seen) if seen else None,
                    fees=Fees(
                        snapshot.base_cost,
                        commission_pct,
                        freight_bands,
                        commission_bands,
                        ads_cost=ads.get(row.mlb_id, Decimal(0)),
                    ),
                    active=tuple(p for p in active[row.mlb_id] if p.price < row.price),
                ),
                offers[row.mlb_id],
            )
        )
    return out


def _offer(d: DecisionOut) -> Offer:
    return Offer(
        mlb_id=d.mlb_id,
        promo_type=d.promo_type,
        promo_id=d.promo_id,
        name=d.promo_name,
        price=d.target_price or Decimal(0),
        rebate=((d.list_price or Decimal(0)) * (d.meli_percentage or Decimal(0)) / 100).quantize(
            Decimal("0.01")
        ),
        min_price=d.min_price,
        max_price=d.max_price,
        starts_at=d.promo_start_date,
        ends_at=d.promo_finish_date,
    )


async def _dismissed(session: AsyncSession) -> frozenset[tuple[str, str]]:
    rows = await session.execute(
        select(MLPromoSuggestionDismissalORM.mlb_id, MLPromoSuggestionDismissalORM.reason).where(
            MLPromoSuggestionDismissalORM.dismissed_at > func.now() - DISMISSED_FOR
        )
    )
    return frozenset((r.mlb_id, r.reason) for r in rows)


def _counts(found: Suggestions) -> dict[str, int]:
    return {
        "recommended": len(found.recommended),
        "decisions": len(found.decisions),
        "disputes_at_a_loss": found.disputes_at_a_loss,
        "dismissed": found.dismissed,
    }


@router.get("")
async def list_suggestions(session: AsyncSession = Depends(db_session)) -> dict[str, Any]:
    rules = await load_margin_rules(session)
    found = suggest_all(
        await load_listings(session),
        rules,
        now=datetime.now(UTC),
        dismissed=await _dismissed(session),
    )
    return {
        "has_rules": rules.min_margin_pct is not None,
        "min_margin_pct": rules.min_margin_pct,
        "burn_off_min_margin_pct": rules.burn_off_min_margin_pct,
        "counts": _counts(found),
        "recommended": [serialize(s) for s in found.recommended],
        "decisions": [serialize(s) for s in found.decisions],
    }


@router.post("/preview")
async def preview_rules(
    body: PromoRulesIn, session: AsyncSession = Depends(db_session)
) -> dict[str, int]:
    """What these rules would suggest today, without saving them."""
    found = suggest_all(
        await load_listings(session),
        body.to_rules(),
        now=datetime.now(UTC),
        dismissed=await _dismissed(session),
    )
    return _counts(found)


class DismissalIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mlb_id: str = Field(min_length=3, max_length=20)
    reason: Literal["dispute", "idle", "burn_off", "below_minimum", "loss"]
    decided_by: str = Field(min_length=1, max_length=120)


@router.post("/dismiss", status_code=status.HTTP_204_NO_CONTENT)
async def dismiss_suggestion(
    body: DismissalIn, session: AsyncSession = Depends(db_session)
) -> None:
    await session.execute(
        pg_insert(MLPromoSuggestionDismissalORM)
        .values(mlb_id=body.mlb_id, reason=body.reason, dismissed_by=body.decided_by)
        .on_conflict_do_update(
            index_elements=["mlb_id", "reason"],
            set_={"dismissed_by": body.decided_by, "dismissed_at": func.now()},
        )
    )
    await session.commit()
    logger.info("promo.suggestion_dismissed", **body.model_dump())


@router.post("/restore", status_code=status.HTTP_204_NO_CONTENT)
async def restore_suggestion(
    body: DismissalIn, session: AsyncSession = Depends(db_session)
) -> None:
    await session.execute(
        delete(MLPromoSuggestionDismissalORM).where(
            MLPromoSuggestionDismissalORM.mlb_id == body.mlb_id,
            MLPromoSuggestionDismissalORM.reason == body.reason,
        )
    )
    await session.commit()
    logger.info("promo.suggestion_restored", **body.model_dump())
