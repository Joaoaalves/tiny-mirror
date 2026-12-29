"""What is running and what was done, ready to be read by a person."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.dependencies import db_session
from tiny_mirror.api.routers.ml_promo_suggestions import load_listings
from tiny_mirror.services.promo_board_service import confirmation
from tiny_mirror.services.promo_suggestion_service import serialize_active

router = APIRouter(prefix="/overview")

_HISTORY_SQL = text(
    """
    WITH sent AS (
        SELECT a.*, COALESCE(a.promo_id, a.promo_type) promo_key,
               row_number() OVER (PARTITION BY a.mlb_id, COALESCE(a.promo_id, a.promo_type)
                                  ORDER BY a.at DESC) = 1 is_latest
          FROM ml_promo_actions a
         WHERE NOT a.dry_run AND a.action <> 'keep'
    )
    SELECT s.id, s.at, s.action, s.mlb_id, s.sku, s.promo_type, s.promo_id, s.decided_by,
           s.price_before, COALESCE(s.price_after, NULLIF(p.price, 0)) price_after,
           s.context->>'margin_pct' margin_pct, s.is_latest,
           l.title, l.thumbnail, l.permalink, p.name promo_name,
           -- Our own mark keeps "started" for days; this is what ML itself shows.
           p.raw->>'status' ml_status, p.last_seen_at seen_at
      FROM sent s
      LEFT JOIN ml_listings l ON l.mlb_id = s.mlb_id
      LEFT JOIN ml_promotions p ON p.mlb_id = s.mlb_id AND p.promo_key = s.promo_key
     ORDER BY s.at DESC LIMIT :limit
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
    now = datetime.now(UTC)
    out = []
    for row in (await session.execute(_HISTORY_SQL, {"limit": limit})).mappings():
        entry = dict(row)
        entry["confirmation"] = confirmation(
            action=entry["action"],
            at=entry["at"],
            ml_status=entry.pop("ml_status"),
            seen_at=entry.pop("seen_at"),
            is_latest=entry.pop("is_latest"),
            now=now,
        )
        out.append(entry)
    return out
