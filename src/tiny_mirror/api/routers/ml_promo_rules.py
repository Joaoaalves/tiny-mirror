"""Minimum promotion margins, configured by the user."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import structlog
from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.dependencies import db_session
from tiny_mirror.infrastructure.orm.models import MLPromoMarginRulesORM
from tiny_mirror.services.promo_margin_service import latest_margin_rules

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/margin-rules")


class MarginRulesOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    min_margin_pct: Decimal | None = None
    burn_off_min_margin_pct: Decimal | None = None
    created_by: str | None = None
    created_at: datetime | None = None


class MarginRulesIn(BaseModel):
    """``None`` turns the rule off. Without a burn-off minimum, products being burned
    off follow the general one."""

    model_config = ConfigDict(extra="forbid")

    min_margin_pct: Decimal | None = Field(ge=0, le=90, decimal_places=2)
    burn_off_min_margin_pct: Decimal | None = Field(ge=-100, le=90, decimal_places=2)
    decided_by: str = Field(min_length=1, max_length=120)

    @model_validator(mode="after")
    def burn_off_is_not_stricter(self) -> MarginRulesIn:
        if self.burn_off_min_margin_pct is None:
            return self
        if self.min_margin_pct is None:
            raise ValueError("defina a margem mínima antes da margem de queima")
        if self.burn_off_min_margin_pct > self.min_margin_pct:
            raise ValueError("a margem de queima não pode ser maior que a margem mínima")
        return self


@router.get("", response_model=MarginRulesOut)
async def get_margin_rules(session: AsyncSession = Depends(db_session)) -> MarginRulesOut:
    row = await latest_margin_rules(session)
    return MarginRulesOut.model_validate(row) if row else MarginRulesOut()


@router.put("", response_model=MarginRulesOut)
async def save_margin_rules(
    body: MarginRulesIn, session: AsyncSession = Depends(db_session)
) -> MarginRulesOut:
    row = MLPromoMarginRulesORM(
        min_margin_pct=body.min_margin_pct,
        burn_off_min_margin_pct=body.burn_off_min_margin_pct,
        created_by=body.decided_by,
    )
    session.add(row)
    await session.commit()
    await session.refresh(row)
    logger.info("promo.margin_rules_saved", **body.model_dump(mode="json"))
    return MarginRulesOut.model_validate(row)
