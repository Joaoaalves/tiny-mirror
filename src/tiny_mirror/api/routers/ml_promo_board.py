"""The promotions screen: every listing, what the rules propose and the limits of each one.

Nothing here writes to Mercado Livre: applying uses the existing write routes.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import delete, func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.dependencies import db_session
from tiny_mirror.api.routers.ml_promo_listing_loader import load_listings
from tiny_mirror.api.routers.ml_promo_rules import PromoRulesIn
from tiny_mirror.infrastructure.orm.models import (
    MLListingORM,
    MLPromoListingLimitsORM,
    MLPromoSuggestionDismissalORM,
)
from tiny_mirror.services.promo_board_service import (
    BoardRow,
    Kind,
    build_board,
    counts,
    serialize_row,
)
from tiny_mirror.services.promo_listing_service import INDIVIDUAL_DISCOUNT, Offer
from tiny_mirror.services.promo_margin_service import (
    Limits,
    MarginRules,
    load_margin_rules,
    promo_margin,
)

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/listings")

DISMISSED_FOR = timedelta(days=30)

_SCHEDULED_SQL = text(
    """
    SELECT mlb_id, promotion_type, promotion_id, name, price, start_date, finish_date,
           COALESCE(original_price * meli_percentage / 100, 0) rebate
      FROM ml_promotions
     WHERE status = 'pending' AND price > 0 AND promotion_type <> 'BANK'
       AND (finish_date IS NULL OR finish_date > now())
     ORDER BY start_date NULLS LAST
    """
)


async def _scheduled(session: AsyncSession) -> dict[str, list[Offer]]:
    out: dict[str, list[Offer]] = defaultdict(list)
    for r in (await session.execute(_SCHEDULED_SQL)).all():
        out[r.mlb_id].append(
            Offer(
                r.mlb_id,
                r.promotion_type,
                r.promotion_id,
                r.name,
                r.price,
                rebate=Decimal(r.rebate),
                starts_at=r.start_date,
                ends_at=r.finish_date,
            )
        )
    return out


async def _own_limits(session: AsyncSession) -> dict[str, Limits]:
    rows = await session.scalars(select(MLPromoListingLimitsORM))
    return {
        r.mlb_id: Limits(r.discount_pct, r.max_discount_pct, r.min_margin_pct, is_own=True)
        for r in rows
    }


async def _dismissed(session: AsyncSession) -> frozenset[tuple[str, str]]:
    rows = await session.execute(
        select(MLPromoSuggestionDismissalORM.mlb_id, MLPromoSuggestionDismissalORM.reason).where(
            MLPromoSuggestionDismissalORM.dismissed_at > func.now() - DISMISSED_FOR
        )
    )
    return frozenset((r.mlb_id, r.reason) for r in rows)


async def load_board(session: AsyncSession, rules: MarginRules) -> list[BoardRow]:
    return build_board(
        await load_listings(session),
        rules,
        now=datetime.now(UTC),
        own_limits=await _own_limits(session),
        scheduled=await _scheduled(session),
        dismissed=await _dismissed(session),
    )


@router.get("")
async def list_listings(session: AsyncSession = Depends(db_session)) -> dict[str, Any]:
    rules = await load_margin_rules(session)
    rows = await load_board(session, rules)
    return {
        "has_rules": rules.are_complete,
        "counts": counts(rows),
        "listings": [serialize_row(row) for row in rows],
    }


@router.post("/preview")
async def preview_rules(
    body: PromoRulesIn, session: AsyncSession = Depends(db_session)
) -> dict[str, int]:
    """What these rules would change today, without saving them."""
    return counts(await load_board(session, body.to_rules()))


class DismissalIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mlb_id: str = Field(min_length=3, max_length=20)
    kind: Kind
    decided_by: str = Field(min_length=1, max_length=120)


@router.post("/dismiss", status_code=status.HTTP_204_NO_CONTENT)
async def dismiss_proposal(body: DismissalIn, session: AsyncSession = Depends(db_session)) -> None:
    await session.execute(
        pg_insert(MLPromoSuggestionDismissalORM)
        .values(mlb_id=body.mlb_id, reason=body.kind, dismissed_by=body.decided_by)
        .on_conflict_do_update(
            index_elements=["mlb_id", "reason"],
            set_={"dismissed_by": body.decided_by, "dismissed_at": func.now()},
        )
    )
    await session.commit()
    logger.info("promo.proposal_dismissed", **body.model_dump(mode="json"))


@router.post("/restore", status_code=status.HTTP_204_NO_CONTENT)
async def restore_proposal(body: DismissalIn, session: AsyncSession = Depends(db_session)) -> None:
    await session.execute(
        delete(MLPromoSuggestionDismissalORM).where(
            MLPromoSuggestionDismissalORM.mlb_id == body.mlb_id,
            MLPromoSuggestionDismissalORM.reason == body.kind,
        )
    )
    await session.commit()
    logger.info("promo.proposal_restored", **body.model_dump(mode="json"))


class LimitsIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    discount_pct: Decimal = Field(ge=5, le=80, decimal_places=2)
    max_discount_pct: Decimal = Field(ge=5, le=80, decimal_places=2)
    min_margin_pct: Decimal = Field(ge=-100, le=90, decimal_places=2)
    decided_by: str = Field(min_length=1, max_length=120)

    @model_validator(mode="after")
    def discount_does_not_pass_the_maximum(self) -> LimitsIn:
        if self.discount_pct > self.max_discount_pct:
            raise ValueError("o desconto não pode ser maior que o máximo")
        return self


class ResetLimitsIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decided_by: str = Field(min_length=1, max_length=120)


@router.put("/{mlb_id}/limits", status_code=status.HTTP_204_NO_CONTENT)
async def save_limits(
    mlb_id: str, body: LimitsIn, session: AsyncSession = Depends(db_session)
) -> None:
    if await session.get(MLListingORM, mlb_id) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Anúncio não encontrado.")
    values = {
        **body.model_dump(exclude={"decided_by"}),
        "updated_by": body.decided_by,
        "updated_at": func.now(),
    }
    await session.execute(
        pg_insert(MLPromoListingLimitsORM)
        .values(mlb_id=mlb_id, **values)
        .on_conflict_do_update(index_elements=["mlb_id"], set_=values)
    )
    await session.commit()
    logger.info("promo.listing_limits_saved", mlb_id=mlb_id, **body.model_dump(mode="json"))


@router.post("/{mlb_id}/limits/reset", status_code=status.HTTP_204_NO_CONTENT)
async def reset_limits(
    mlb_id: str, body: ResetLimitsIn, session: AsyncSession = Depends(db_session)
) -> None:
    """Back to the general rules."""
    await session.execute(
        delete(MLPromoListingLimitsORM).where(MLPromoListingLimitsORM.mlb_id == mlb_id)
    )
    await session.commit()
    logger.info("promo.listing_limits_reset", mlb_id=mlb_id, decided_by=body.decided_by)


@router.get("/{mlb_id}/at-discount")
async def price_at_discount(
    mlb_id: str,
    pct: Annotated[list[Decimal], Query(min_length=1, max_length=4)],
    session: AsyncSession = Depends(db_session),
) -> list[dict[str, Any]]:
    """Price and what is left of the sale at each discount."""
    listing = await session.get(MLListingORM, mlb_id)
    if listing is None or not listing.price:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Anúncio não encontrado.")
    if any(not 0 <= p < 100 for p in pct):
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, detail="Desconto inválido.")
    out = []
    for p in pct:
        price = (listing.price * (100 - p) / 100).quantize(Decimal("0.01"))
        margin = await promo_margin(
            session, mlb_id=mlb_id, promo_type=INDIVIDUAL_DISCOUNT, price=price
        )
        out.append(
            {
                "discount_pct": p,
                "price": price,
                "margin": margin and margin.value,
                "margin_pct": margin and margin.pct,
            }
        )
    return out
