"""Reads every active listing with its costs, sales, visits and promotions."""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.routers.ml_promotions import DecisionOut, list_available_promotions
from tiny_mirror.infrastructure.orm.models import (
    MLCostsSnapshotORM,
    MLFlexFeeCalibrationORM,
)
from tiny_mirror.services.ads_cost_service import ads_cost_per_sale
from tiny_mirror.services.pricing_service import apply_flex_calibration
from tiny_mirror.services.promo_listing_service import (
    ActivePromo,
    Fees,
    Listing,
    Offer,
)
from tiny_mirror.services.promo_margin_service import BURN_OFF_STATUS

# The catalog is read daily; an old reading says nothing about today's dispute.
_LISTINGS_SQL = text(
    """
    SELECT l.mlb_id, l.sku, l.title, l.thumbnail, l.permalink, l.price, l.logistic_type,
           l.linked_mlb_ids, COALESCE(l.available_quantity, 0) stock,
           COALESCE(c.catalog_listing, false) is_catalog,
           fresh.status catalog_status,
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
                    is_catalog=row.is_catalog,
                    catalog_status=row.catalog_status,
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
        starts_at=d.promo_start_date,
        ends_at=d.promo_finish_date,
    )
