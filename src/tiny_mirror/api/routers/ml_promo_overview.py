"""What is running and what was done, ready to be read by a person."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.dependencies import db_session
from tiny_mirror.api.routers.ml_promo_suggestions import load_listings
from tiny_mirror.services.promo_suggestion_service import serialize_active

router = APIRouter(prefix="/overview")

_HISTORY_SQL = text(
    """
    SELECT a.id, a.at, a.action, a.mlb_id, a.sku, a.promo_type, a.decided_by,
           a.price_before, a.price_after, a.context->>'margin_pct' margin_pct,
           l.title, l.thumbnail, l.permalink, p.name promo_name
      FROM ml_promo_actions a
      LEFT JOIN ml_listings l ON l.mlb_id = a.mlb_id
      LEFT JOIN LATERAL (
           SELECT name FROM ml_promotions
            WHERE mlb_id = a.mlb_id AND promotion_id = a.promo_id LIMIT 1) p ON true
     WHERE NOT a.dry_run AND a.action <> 'keep'
     ORDER BY a.at DESC LIMIT :limit
    """
)


@router.get("/active")
async def active_promotions(session: AsyncSession = Depends(db_session)) -> list[dict[str, Any]]:
    """Every running promotion, best sellers first. The first one of a listing sets its price."""
    listings = [listing for listing, _ in await load_listings(session)]
    listings.sort(key=lambda listing: listing.sold_30d, reverse=True)
    return [row for listing in listings for row in serialize_active(listing)]


@router.get("/history")
async def promotion_history(
    limit: Annotated[int, Query(ge=1, le=500)] = 200,
    session: AsyncSession = Depends(db_session),
) -> list[dict[str, Any]]:
    """What was really sent to Mercado Livre, newest first."""
    rows = await session.execute(_HISTORY_SQL, {"limit": limit})
    return [dict(r) for r in rows.mappings()]
