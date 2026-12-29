"""Average ads spend per sale, deducted from every margin.

ML does not say which sale came from an ad, so the spend of the last 30 days is split
over everything the listing sold in the same days. A listing that spent without selling
has no sale to charge and stays out.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import structlog
from sqlalchemy import delete, insert, text
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.infrastructure.orm.models import MLListingAdsCostORM
from tiny_mirror.services.ml_ads_service import MLAdsService

logger = structlog.get_logger(__name__)

WINDOW_DAYS = 30
_BRT = ZoneInfo("America/Sao_Paulo")

# A catalog listing and its twin sell the same product: spend and sales are added up.
_PER_SALE_SQL = text(
    """
    WITH sold AS (
        SELECT mlb_id, sum(qty) units FROM ml_sales_daily
         WHERE sale_date BETWEEN (SELECT min(date_from) FROM ml_listing_ads_costs)
                             AND (SELECT max(date_to) FROM ml_listing_ads_costs)
         GROUP BY mlb_id
    ), family AS (
        SELECT mlb_id, mlb_id::text member FROM ml_listings
        UNION
        SELECT mlb_id, jsonb_array_elements_text(linked_mlb_ids) FROM ml_listings
         WHERE jsonb_typeof(linked_mlb_ids) = 'array'
    )
    SELECT f.mlb_id, round(sum(a.cost) / sum(s.units), 2) per_sale
      FROM family f
      LEFT JOIN ml_listing_ads_costs a ON a.mlb_id = f.member
      LEFT JOIN sold s ON s.mlb_id = f.member
     WHERE CAST(:mlb_ids AS text[]) IS NULL OR f.mlb_id = ANY(:mlb_ids)
     GROUP BY f.mlb_id
    HAVING sum(a.cost) > 0 AND sum(s.units) > 0
    """
)


async def ads_cost_per_sale(
    session: AsyncSession, mlb_ids: Sequence[str] | None = None
) -> dict[str, Decimal]:
    """Listings without ads, or without sales, are absent."""
    rows = await session.execute(
        _PER_SALE_SQL, {"mlb_ids": None if mlb_ids is None else list(mlb_ids)}
    )
    return {row.mlb_id: row.per_sale for row in rows.all()}


async def sync_ads_costs(ads_service: MLAdsService) -> int:
    """Replace the spend of every listing. When ML fails, the last one read stays."""
    date_to = datetime.now(_BRT).date() - timedelta(days=1)
    date_from = date_to - timedelta(days=WINDOW_DAYS - 1)
    costs = await ads_service.listing_costs(date_from, date_to)
    async with AsyncSessionLocal() as session, session.begin():
        await session.execute(delete(MLListingAdsCostORM))
        if costs:
            await session.execute(
                insert(MLListingAdsCostORM),
                [
                    {"mlb_id": mlb_id, "cost": cost, "date_from": date_from, "date_to": date_to}
                    for mlb_id, cost in costs.items()
                ],
            )
    logger.info("ml_ads_costs.synced", listings=len(costs), cost=str(sum(costs.values())))
    return len(costs)
