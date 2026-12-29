"""Plans: Leon prepares the changes, the user reads them and confirms them once.

Preparing never writes to Mercado Livre. Only ``/confirm`` does.
"""

from __future__ import annotations

import uuid
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any
from zoneinfo import ZoneInfo

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.dependencies import db_session
from tiny_mirror.api.routers.ml_promo_board import load_board
from tiny_mirror.api.routers.ml_promo_plan_runner import start_plan
from tiny_mirror.api.routers.ml_promotions import _service_dep
from tiny_mirror.infrastructure.orm.models import MLPromoPlanItemORM, MLPromoPlanORM
from tiny_mirror.services.ml_promotion_service import CO_PARTICIPATION_TYPES, MLPromotionService
from tiny_mirror.services.promo_board_service import discount_pct
from tiny_mirror.services.promo_listing_service import INDIVIDUAL_DISCOUNT
from tiny_mirror.services.promo_margin_service import Limits, load_margin_rules
from tiny_mirror.services.promo_plan_service import (
    Change,
    PlanAction,
    Selection,
    Step,
    build_changes,
    serialize_left_out,
    unknown_ids,
)

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/plans")

# Prices and offers move: an old plan has to be prepared again.
_VALID_FOR = timedelta(hours=24)
_BRT = ZoneInfo("America/Sao_Paulo")
# Promotions that need no campaign: our own discount, and the best of the reduced fees.
_TYPES_ALONE = CO_PARTICIPATION_TYPES | {INDIVIDUAL_DISCOUNT}

Names = Annotated[list[str], Field(default_factory=list, max_length=1000)]
Percent = Annotated[Decimal, Field(ge=5, le=80, decimal_places=2)]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SelectionIn(_Strict):
    all: bool = False
    mlb_ids: Names
    skus: Names
    search: str | None = Field(default=None, min_length=2, max_length=120)
    in_promo_id: str | None = None
    except_mlb_ids: Names
    except_skus: Names

    def to_selection(self) -> Selection:
        def names(values: list[str]) -> frozenset[str]:
            return frozenset(v.strip().upper() for v in values)

        return Selection(
            is_all=self.all,
            mlb_ids=names(self.mlb_ids),
            skus=names(self.skus),
            search=self.search,
            in_promo_id=self.in_promo_id,
            except_mlb_ids=names(self.except_mlb_ids),
            except_skus=names(self.except_skus),
        )


class PlanLimitsIn(_Strict):
    discount_pct: Percent
    max_discount_pct: Percent
    min_margin_pct: Decimal = Field(ge=-100, le=90, decimal_places=2)

    @model_validator(mode="after")
    def discount_does_not_pass_the_maximum(self) -> PlanLimitsIn:
        if self.discount_pct > self.max_discount_pct:
            raise ValueError("o desconto não pode ser maior que o máximo")
        return self


class StepIn(_Strict):
    action: PlanAction
    listings: SelectionIn
    new_campaign: bool = False
    promo_id: str | None = None
    promo_type: str | None = None
    price: Decimal | None = Field(default=None, gt=0, decimal_places=2)
    discount_pct: Percent | None = None
    limits: PlanLimitsIn | None = None

    @model_validator(mode="after")
    def says_enough(self) -> StepIn:
        if self.listings.to_selection().is_empty:
            raise ValueError("diga quais anúncios, ou all=true")
        if self.price and self.discount_pct is not None:
            raise ValueError("use preço ou desconto, não os dois")
        targets = [self.new_campaign, bool(self.promo_id), self.promo_type in _TYPES_ALONE]
        if self.action == PlanAction.ENTER and (
            sum(targets[:2]) > 1 or not any(targets) or (self.new_campaign and self.promo_type)
        ):
            raise ValueError(
                "enter exige um destino: new_campaign, promo_id, promo_type=PRICE_DISCOUNT "
                "ou promo_type=SMART (redução de tarifas)"
            )
        if self.action == PlanAction.REPRICE and not self.price and self.discount_pct is None:
            raise ValueError("reprice exige preço ou desconto")
        if (self.action == PlanAction.LIMITS) is not (self.limits is not None):
            raise ValueError("limits só vale, e é obrigatório, na ação limits")
        return self

    def to_step(self) -> Step:
        return Step(
            action=self.action,
            selection=self.listings.to_selection(),
            promo_type=self.promo_type,
            promo_id=self.promo_id,
            is_new_campaign=self.new_campaign,
            price=self.price,
            discount_pct=self.discount_pct,
            limits=Limits(**self.limits.model_dump()) if self.limits else None,
        )


class CampaignIn(_Strict):
    name: str = Field(min_length=3, max_length=60)
    start_date: date
    end_date: date

    @model_validator(mode="after")
    def dates_make_sense(self) -> CampaignIn:
        if self.start_date < datetime.now(_BRT).date():
            raise ValueError("a campanha não pode começar no passado")
        if self.end_date < self.start_date:
            raise ValueError("a campanha termina antes de começar")
        return self


class PlanIn(_Strict):
    requester: str = Field(min_length=1, max_length=120)
    title: str = Field(min_length=3, max_length=160)
    campaign: CampaignIn | None = None
    steps: list[StepIn] = Field(default_factory=list, max_length=20)

    @model_validator(mode="after")
    def campaign_and_steps_match(self) -> PlanIn:
        if not self.campaign and not self.steps:
            raise ValueError("o plano está vazio")
        if not self.campaign and any(step.new_campaign for step in self.steps):
            raise ValueError("new_campaign exige os dados da campanha")
        return self


class DecisionIn(_Strict):
    decided_by: str = Field(min_length=1, max_length=120)


@router.post("", status_code=status.HTTP_201_CREATED)
async def prepare_plan(
    body: PlanIn,
    session: AsyncSession = Depends(db_session),
    service: MLPromotionService = Depends(_service_dep),
) -> dict[str, Any]:
    """Replaces the plan the same person had not confirmed yet."""
    if body.campaign and any(
        campaign.get("name") == body.campaign.name
        for campaign in await service.list_seller_campaigns()
    ):
        raise HTTPException(
            status.HTTP_409_CONFLICT, detail="Já existe uma campanha com este nome."
        )
    rows = await load_board(session, await load_margin_rules(session))
    steps = [step.to_step() for step in body.steps]
    changes, left_out = build_changes(rows, steps)
    if not changes and not body.campaign:
        reasons = Counter(x.reason for x in left_out)
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "message": "Nenhum anúncio pode fazer essa mudança.",
                "reasons": dict(reasons),
                "not_found": unknown_ids(rows, steps),
            },
        )
    await session.execute(
        update(MLPromoPlanORM)
        .where(MLPromoPlanORM.requester == body.requester, MLPromoPlanORM.status == "draft")
        .values(status="cancelled", finished_at=datetime.now(UTC))
    )
    plan = MLPromoPlanORM(
        id=uuid.uuid4().hex[:12],
        requester=body.requester,
        title=body.title,
        status="draft",
        campaign_name=body.campaign and body.campaign.name,
        campaign_start=body.campaign and body.campaign.start_date,
        campaign_end=body.campaign and body.campaign.end_date,
        left_out=serialize_left_out(left_out),
        created_at=datetime.now(UTC),
    )
    session.add(plan)
    await session.flush()
    session.add_all(_item(plan.id, change) for change in changes)
    await session.commit()
    logger.info(
        "promo_plan.prepared",
        plan_id=plan.id,
        requester=body.requester,
        changes=len(changes),
        left_out=len(left_out),
    )
    return {**await _read(session, plan), "not_found": unknown_ids(rows, steps)}


def _item(plan_id: str, change: Change) -> MLPromoPlanItemORM:
    listing, result, limits = change.row.listing, change.result, change.limits
    return MLPromoPlanItemORM(
        plan_id=plan_id,
        action=change.action,
        mlb_id=listing.mlb_id,
        sku=listing.sku,
        title=listing.title,
        promo_type=change.promo_type,
        promo_id=change.promo_id,
        promo_name=change.promo_name,
        price_before=change.price_before,
        price=result and result.price,
        discount_pct=result and discount_pct(result.price, listing.full_price),
        margin=result and result.value,
        margin_pct=result and result.pct,
        limits=limits
        and {
            "discount_pct": str(limits.discount_pct),
            "max_discount_pct": str(limits.max_discount_pct),
            "min_margin_pct": str(limits.min_margin_pct),
        },
        status="waiting",
    )


@router.get("")
async def list_plans(
    requester: str,
    limit: Annotated[int, Query(ge=1, le=50)] = 20,
    session: AsyncSession = Depends(db_session),
) -> list[dict[str, Any]]:
    plans = await session.scalars(
        select(MLPromoPlanORM)
        .where(MLPromoPlanORM.requester == requester)
        .order_by(MLPromoPlanORM.created_at.desc())
        .limit(limit)
    )
    return [await _read(session, plan) for plan in plans.all()]


@router.get("/{plan_id}")
async def get_plan(plan_id: str, session: AsyncSession = Depends(db_session)) -> dict[str, Any]:
    return await _read(session, await _find(session, plan_id))


@router.post("/{plan_id}/confirm", status_code=status.HTTP_202_ACCEPTED)
async def confirm_plan(
    plan_id: str,
    body: DecisionIn,
    session: AsyncSession = Depends(db_session),
    service: MLPromotionService = Depends(_service_dep),
) -> dict[str, Any]:
    now = datetime.now(UTC)
    started = await session.scalar(
        update(MLPromoPlanORM)
        .where(
            MLPromoPlanORM.id == plan_id,
            MLPromoPlanORM.status.in_(("draft", "interrupted")),
            MLPromoPlanORM.created_at > now - _VALID_FOR,
        )
        .values(status="running", decided_by=body.decided_by, decided_at=now, finished_at=None)
        .returning(MLPromoPlanORM.id)
    )
    await session.commit()
    plan = await _find(session, plan_id)
    if started is None:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            detail="Este plano venceu. Peça de novo ao Leon."
            if _is_expired(plan)
            else "Este plano já foi decidido.",
        )
    logger.info("promo_plan.confirmed", plan_id=plan_id, decided_by=body.decided_by)
    start_plan(plan_id, service)
    return await _read(session, plan)


@router.post("/{plan_id}/cancel")
async def cancel_plan(
    plan_id: str, body: DecisionIn, session: AsyncSession = Depends(db_session)
) -> dict[str, Any]:
    """Stops what was not sent yet. What Mercado Livre already took stays."""
    await session.execute(
        update(MLPromoPlanORM)
        .where(
            MLPromoPlanORM.id == plan_id,
            MLPromoPlanORM.status.in_(("draft", "running", "interrupted")),
        )
        .values(status="cancelled", finished_at=datetime.now(UTC))
    )
    await session.commit()
    logger.info("promo_plan.cancelled", plan_id=plan_id, decided_by=body.decided_by)
    return await _read(session, await _find(session, plan_id))


async def _find(session: AsyncSession, plan_id: str) -> MLPromoPlanORM:
    plan = await session.get(MLPromoPlanORM, plan_id, populate_existing=True)
    if plan is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Plano não encontrado.")
    return plan


def _is_expired(plan: MLPromoPlanORM) -> bool:
    is_open = plan.status in ("draft", "interrupted")
    return is_open and plan.created_at < datetime.now(UTC) - _VALID_FOR


async def _read(session: AsyncSession, plan: MLPromoPlanORM) -> dict[str, Any]:
    items = (
        await session.scalars(
            select(MLPromoPlanItemORM)
            .where(MLPromoPlanItemORM.plan_id == plan.id)
            .order_by(MLPromoPlanItemORM.id)
        )
    ).all()
    return {
        "id": plan.id,
        "title": plan.title,
        "status": "expired" if _is_expired(plan) else plan.status,
        "campaign": plan.campaign_name
        and {
            "id": plan.campaign_id,
            "name": plan.campaign_name,
            "start_date": plan.campaign_start,
            "end_date": plan.campaign_end,
        },
        "error": plan.error,
        "created_at": plan.created_at,
        "items": [
            {
                "id": item.id,
                "action": item.action,
                "mlb_id": item.mlb_id,
                "sku": item.sku,
                "title": item.title,
                "promo_type": item.promo_type,
                "promo_name": item.promo_name
                or (plan.campaign_name if not item.promo_id else None),
                "price_before": item.price_before,
                "price": item.price,
                "discount_pct": item.discount_pct,
                "margin": item.margin,
                "margin_pct": item.margin_pct,
                "limits": item.limits,
                "status": item.status,
                "message": item.message,
            }
            for item in items
        ],
        "left_out": plan.left_out,
    }
