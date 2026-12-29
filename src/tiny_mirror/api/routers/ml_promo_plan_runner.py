"""Sends a confirmed plan to Mercado Livre, one listing at a time per slot, through the same
routes the screen uses: minimum margin, history and mirror behave the same."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import structlog
from fastapi import HTTPException
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.routers.ml_promo_board import LimitsIn, save_limits
from tiny_mirror.api.routers.ml_promotions import (
    CreatePriceDiscountIn,
    EnrollCampaignItemIn,
    EnrollOfferIn,
    ExitPromoIn,
    ModifyPromoIn,
    activate_smart_endpoint,
    create_price_discount_direct,
    enroll_campaign_item,
    exit_promotion_endpoint,
    modify_promotion_endpoint,
)
from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.exceptions import TinyMirrorException
from tiny_mirror.infrastructure.orm.models import MLPromoPlanItemORM, MLPromoPlanORM
from tiny_mirror.services.ml_promotion_service import (
    CO_PARTICIPATION_TYPES,
    MLPromotionService,
    is_ml_accepted,
)
from tiny_mirror.services.promo_listing_service import INDIVIDUAL_DISCOUNT
from tiny_mirror.services.promo_plan_service import OWN_CAMPAIGN, PlanAction

logger = structlog.get_logger(__name__)

_SLOTS = 4
_SOURCE = "plan"
# ML takes a while to accept listings in a campaign it has just created.
_CAMPAIGN_CHECKS = 20
_CAMPAIGN_CHECK_EVERY = 15.0

_running: set[asyncio.Task[None]] = set()


class CampaignError(Exception):
    """Mercado Livre did not create the campaign. The message is shown to the user."""


def start_plan(plan_id: str, service: MLPromotionService) -> None:
    task = asyncio.create_task(run_plan(plan_id, service))
    _running.add(task)
    task.add_done_callback(_running.discard)


async def mark_interrupted_plans() -> None:
    """A restart stops a plan halfway. It only goes on when the user says so."""
    async with AsyncSessionLocal() as session:
        await session.execute(
            update(MLPromoPlanORM)
            .where(MLPromoPlanORM.status == "running")
            .values(status="interrupted")
        )
        await session.commit()


async def run_plan(plan_id: str, service: MLPromotionService) -> None:
    log = logger.bind(plan_id=plan_id)
    try:
        await _run(plan_id, service)
    except CampaignError as error:
        log.warning("promo_plan.campaign_refused", error=str(error))
        await _finish(plan_id, "failed", error=str(error))
    except Exception:
        log.exception("promo_plan.crashed")
        await _finish(plan_id, "interrupted")
    else:
        log.info("promo_plan.finished")


async def _run(plan_id: str, service: MLPromotionService) -> None:
    async with AsyncSessionLocal() as session:
        plan = await session.get_one(MLPromoPlanORM, plan_id)
        items = (
            await session.scalars(
                select(MLPromoPlanItemORM)
                .where(
                    MLPromoPlanItemORM.plan_id == plan_id,
                    MLPromoPlanItemORM.status == "waiting",
                )
                .order_by(MLPromoPlanItemORM.id)
            )
        ).all()
        session.expunge_all()
    campaign_id = plan.campaign_id
    if plan.campaign_name and not campaign_id:
        campaign_id = await _create_campaign(plan, service)
        await _update_plan(plan_id, campaign_id=campaign_id)
        await _wait_for_campaign(campaign_id, service)

    slots = asyncio.Semaphore(_SLOTS)

    async def send(item: MLPromoPlanItemORM) -> None:
        async with slots:
            if await _status(plan_id) == "running":
                await _send_item(item, campaign_id, plan.decided_by or "", service)

    await asyncio.gather(*(send(item) for item in items))
    if await _status(plan_id) == "running":
        await _finish(plan_id, "done")


async def _create_campaign(plan: MLPromoPlanORM, service: MLPromotionService) -> str:
    if not (plan.campaign_name and plan.campaign_start and plan.campaign_end):
        raise CampaignError("Faltam o nome ou as datas da campanha.")
    for campaign in await service.list_seller_campaigns():
        if campaign.get("name") != plan.campaign_name:
            continue
        # ML may have created it and not answered: the same plan goes on with it.
        if str(campaign.get("start_date", ""))[:10] == plan.campaign_start.isoformat():
            return str(campaign["id"])
        raise CampaignError("Já existe uma campanha com este nome.")
    result = await service.create_seller_campaign(
        name=plan.campaign_name, start_date=plan.campaign_start, finish_date=plan.campaign_end
    )
    response = result["response"]
    campaign_id = response.get("id") if isinstance(response, dict) else None
    if not is_ml_accepted(result["status_code"]) or not campaign_id:
        raise CampaignError(f"O Mercado Livre não criou a campanha: {_reason(response)}")
    return str(campaign_id)


async def _wait_for_campaign(campaign_id: str, service: MLPromotionService) -> None:
    for _ in range(_CAMPAIGN_CHECKS):
        if await service.list_campaign_candidates(campaign_id, OWN_CAMPAIGN):
            return
        await asyncio.sleep(_CAMPAIGN_CHECK_EVERY)
    logger.warning("promo_plan.campaign_still_empty", campaign_id=campaign_id)


async def _send_item(
    item: MLPromoPlanItemORM, campaign_id: str | None, decided_by: str, service: MLPromotionService
) -> None:
    status, message = "sent", None
    try:
        async with AsyncSessionLocal() as session:
            await _write_for(item, campaign_id, decided_by)(session, service)
    except HTTPException as error:
        status, message = "failed", _reason(error.detail)
    except TinyMirrorException as error:
        status, message = "failed", error.message
    except Exception:
        logger.exception("promo_plan.item_crashed", plan_id=item.plan_id, mlb_id=item.mlb_id)
        status, message = "failed", "Não deu para enviar. Tente de novo."
    async with AsyncSessionLocal() as session:
        await session.execute(
            update(MLPromoPlanItemORM)
            .where(MLPromoPlanItemORM.id == item.id)
            .values(status=status, message=message)
        )
        await session.commit()


Write = Callable[[AsyncSession, MLPromotionService], Awaitable[Any]]


def _write_for(item: MLPromoPlanItemORM, campaign_id: str | None, decided_by: str) -> Write:
    """Never allows a price below the minimum margin."""
    if item.action == PlanAction.LIMITS:
        limits = LimitsIn(**(item.limits or {}), decided_by=decided_by)
        return lambda session, _: save_limits(item.mlb_id, limits, session)
    promo_type = item.promo_type or ""
    if item.action == PlanAction.LEAVE:
        leave = ExitPromoIn(
            mlb_id=item.mlb_id,
            promo_type=promo_type,
            promo_id=item.promo_id,
            decided_by=decided_by,
            source=_SOURCE,
        )
        return lambda session, service: exit_promotion_endpoint(leave, session, service)
    if promo_type in CO_PARTICIPATION_TYPES:
        accept = EnrollOfferIn(
            mlb_id=item.mlb_id,
            promo_type=promo_type,
            promo_id=item.promo_id,
            decided_by=decided_by,
        )
        return lambda session, service: activate_smart_endpoint(accept, session, service)
    if item.price is None:
        raise ValueError("a change of price needs a price")
    if item.action == PlanAction.REPRICE:
        reprice = ModifyPromoIn(
            mlb_id=item.mlb_id,
            new_price=item.price,
            promo_id=item.promo_id,
            promo_type=promo_type,
            current_price=item.price_before,
            decided_by=decided_by,
        )
        return lambda session, service: modify_promotion_endpoint(reprice, session, service)
    if promo_type == INDIVIDUAL_DISCOUNT:
        discount = CreatePriceDiscountIn(
            mlb_id=item.mlb_id, deal_price=item.price, decided_by=decided_by, source=_SOURCE
        )
        return lambda session, service: create_price_discount_direct(discount, session, service)
    enroll = EnrollCampaignItemIn(
        mlb_id=item.mlb_id,
        promotion_id=item.promo_id or campaign_id or "",
        promotion_type=promo_type,
        deal_price=item.price,
        decided_by=decided_by,
        source=_SOURCE,
    )
    return lambda session, service: enroll_campaign_item(enroll, session, service)


def _reason(detail: Any) -> str:
    """The sentence inside ML's answer, wherever the route put it."""
    for key in ("response", "message", "error"):
        if isinstance(detail, dict) and detail.get(key):
            return _reason(detail[key])
    return str(detail or "sem resposta")[:300]


async def _status(plan_id: str) -> str | None:
    async with AsyncSessionLocal() as session:
        status: str | None = await session.scalar(
            select(MLPromoPlanORM.status).where(MLPromoPlanORM.id == plan_id)
        )
        return status


async def _finish(plan_id: str, status: str, *, error: str | None = None) -> None:
    await _update_plan(plan_id, status=status, error=error, finished_at=datetime.now(UTC))


async def _update_plan(plan_id: str, **values: Any) -> None:
    async with AsyncSessionLocal() as session:
        await session.execute(
            update(MLPromoPlanORM).where(MLPromoPlanORM.id == plan_id).values(**values)
        )
        await session.commit()
