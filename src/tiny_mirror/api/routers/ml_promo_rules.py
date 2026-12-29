"""What counts as a good promotion, configured by the user."""

from __future__ import annotations

from dataclasses import asdict, fields
from datetime import datetime
from decimal import Decimal

import structlog
from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.dependencies import db_session
from tiny_mirror.infrastructure.orm.models import MLPromoMarginRulesORM
from tiny_mirror.services.promo_margin_service import MarginRules, latest_margin_rules

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/margin-rules")


class MarginRulesOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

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
    created_by: str | None = None
    created_at: datetime | None = None


class PromoRulesIn(BaseModel):
    """``None`` turns the rule off. Without a burn-off minimum, products being burned
    off follow the general one."""

    model_config = ConfigDict(extra="forbid")

    min_margin_pct: Decimal | None = Field(ge=0, le=90, decimal_places=2)
    burn_off_min_margin_pct: Decimal | None = Field(ge=-100, le=90, decimal_places=2)
    dispute_enabled: bool = True
    idle_enabled: bool = True
    idle_days: int = Field(default=30, ge=1, le=365)
    burn_off_enabled: bool = True
    min_stock: int = Field(default=3, ge=0, le=100_000)
    discount_pct: Decimal | None = Field(default=None, ge=5, le=80, decimal_places=2)
    max_discount_pct: Decimal | None = Field(default=None, ge=5, le=80, decimal_places=2)
    burn_off_discount_pct: Decimal | None = Field(default=None, ge=5, le=80, decimal_places=2)
    burn_off_max_discount_pct: Decimal | None = Field(default=None, ge=5, le=80, decimal_places=2)

    @model_validator(mode="after")
    def burn_off_is_not_stricter(self) -> PromoRulesIn:
        if self.burn_off_min_margin_pct is None:
            return self
        if self.min_margin_pct is None:
            raise ValueError("defina a margem mínima antes da margem de queima")
        if self.burn_off_min_margin_pct > self.min_margin_pct:
            raise ValueError("a margem de queima não pode ser maior que a margem mínima")
        return self

    @model_validator(mode="after")
    def discounts_do_not_pass_their_maximum(self) -> PromoRulesIn:
        pairs = (
            (self.discount_pct, self.max_discount_pct),
            (self.burn_off_discount_pct, self.burn_off_max_discount_pct),
        )
        if any(d is not None and m is not None and d > m for d, m in pairs):
            raise ValueError("o desconto não pode ser maior que o máximo")
        return self

    def to_rules(self) -> MarginRules:
        return MarginRules(**self.model_dump(include={f.name for f in fields(MarginRules)}))


class MarginRulesIn(PromoRulesIn):
    decided_by: str = Field(min_length=1, max_length=120)


@router.get("", response_model=MarginRulesOut)
async def get_margin_rules(session: AsyncSession = Depends(db_session)) -> MarginRulesOut:
    row = await latest_margin_rules(session)
    return MarginRulesOut.model_validate(row) if row else MarginRulesOut()


@router.put("", response_model=MarginRulesOut)
async def save_margin_rules(
    body: MarginRulesIn, session: AsyncSession = Depends(db_session)
) -> MarginRulesOut:
    row = MLPromoMarginRulesORM(**asdict(body.to_rules()), created_by=body.decided_by)
    session.add(row)
    await session.commit()
    await session.refresh(row)
    logger.info("promo.margin_rules_saved", **body.model_dump(mode="json"))
    return MarginRulesOut.model_validate(row)
