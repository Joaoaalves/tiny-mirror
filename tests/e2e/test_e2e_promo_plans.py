"""Plans against a real Postgres. Mercado Livre is always a mock."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, timedelta
from typing import Any

import httpx
import pytest
import pytest_asyncio
from fastapi import HTTPException
from sqlalchemy import delete, update
from sqlalchemy.ext.asyncio import AsyncSession

from tests.e2e.test_e2e_promo_board import MLB, SKU, USER, _save_rules
from tests.e2e.test_e2e_promo_board import session as board_session  # noqa: F401
from tests.unit.test_ml_promo_safe_writes import _service
from tiny_mirror.api.routers import ml_promo_plan_runner as runner
from tiny_mirror.api.routers.ml_promo_plans import (
    DecisionIn,
    PlanIn,
    cancel_plan,
    confirm_plan,
    get_plan,
    list_plans,
    prepare_plan,
)
from tiny_mirror.infrastructure.orm.models import (
    MLPromoActionORM,
    MLPromoDecisionORM,
    MLPromoListingLimitsORM,
    MLPromoPlanORM,
)
from tiny_mirror.services.ml_promotion_service import MLPromotionService

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]

ME = "e2e-plans"
BY = DecisionIn(decided_by=USER)
CAMPAIGN = {
    "name": "Queima e2e",
    "start_date": str(date.today() + timedelta(days=5)),
    "end_date": str(date.today() + timedelta(days=9)),
}


@pytest_asyncio.fixture
async def db(board_session: AsyncSession) -> AsyncIterator[AsyncSession]:  # noqa: F811
    await _clean(board_session)
    await _save_rules(board_session)
    yield board_session
    await board_session.rollback()
    await _clean(board_session)


async def _clean(db: AsyncSession) -> None:
    await db.execute(delete(MLPromoPlanORM).where(MLPromoPlanORM.requester == ME))
    await db.execute(delete(MLPromoDecisionORM).where(MLPromoDecisionORM.mlb_id == MLB))
    await db.commit()


def _plan(*steps: dict[str, Any], **changes: Any) -> PlanIn:
    named = [{"listings": {"skus": [SKU]}, **step} for step in steps]
    return PlanIn.model_validate({"requester": ME, "title": "Teste", "steps": named, **changes})


async def _settle() -> None:
    await asyncio.gather(*runner._running)


async def test_preparing_sends_nothing(db: AsyncSession) -> None:
    service, writes = _service([])
    plan = await prepare_plan(
        _plan({"action": "enter", "new_campaign": True}, campaign=CAMPAIGN), db, service
    )
    [item] = plan["items"]
    assert (plan["status"], item["price"], item["discount_pct"]) == ("draft", 70, 30)
    assert item["promo_name"] == "Queima e2e"
    assert writes == []


async def test_confirming_creates_the_campaign_and_enrolls(
    db: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[str] = []

    def answer(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            is_items = request.url.path.endswith("/items")
            return httpx.Response(200, json={"results": [{"id": MLB}] if is_items else []})
        sent.append(request.url.path)
        return httpx.Response(201, json={"id": "C-E2E"})

    service, _ = _service([])
    service = MLPromotionService(
        token_service=service._token_service,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(answer)),
    )
    plan = await prepare_plan(
        _plan({"action": "enter", "new_campaign": True}, campaign=CAMPAIGN), db, service
    )
    assert (await confirm_plan(plan["id"], BY, db, service))["status"] == "running"
    await _settle()
    after = await get_plan(plan["id"], db)
    assert (after["status"], after["campaign"]["id"]) == ("done", "C-E2E")
    assert [i["status"] for i in after["items"]] == ["sent"]
    assert sent == ["/seller-promotions/promotions", f"/seller-promotions/items/{MLB}"]
    with pytest.raises(HTTPException) as again:
        await confirm_plan(plan["id"], BY, db, service)
    assert again.value.status_code == 409
    action = (
        await db.execute(MLPromoActionORM.__table__.select().where(MLPromoActionORM.mlb_id == MLB))
    ).one()
    assert (action.promo_id, action.decided_by) == ("C-E2E", USER)


async def test_a_refusal_is_kept_with_its_reason(db: AsyncSession) -> None:
    service, _ = _service([], write=httpx.Response(400, json={"message": "Item sem permissão"}))
    plan = await prepare_plan(
        _plan({"action": "enter", "promo_type": "PRICE_DISCOUNT"}), db, service
    )
    await confirm_plan(plan["id"], BY, db, service)
    await _settle()
    after = await get_plan(plan["id"], db)
    [item] = after["items"]
    assert (after["status"], item["status"]) == ("done", "failed")
    assert item["message"] == "Item sem permissão"


async def test_a_refused_campaign_stops_the_plan(db: AsyncSession) -> None:
    service, writes = _service([], write=httpx.Response(400, json={"message": "Invalid name"}))
    plan = await prepare_plan(
        _plan({"action": "enter", "new_campaign": True}, campaign=CAMPAIGN), db, service
    )
    await confirm_plan(plan["id"], BY, db, service)
    await _settle()
    after = await get_plan(plan["id"], db)
    assert after["status"] == "failed" and "Invalid name" in after["error"]
    assert len(writes) == 1
    assert [i["status"] for i in after["items"]] == ["waiting"]


async def test_limits_are_saved_without_mercado_livre(db: AsyncSession) -> None:
    service, writes = _service([])
    limits = {"discount_pct": "20", "max_discount_pct": "25", "min_margin_pct": "12"}
    plan = await prepare_plan(_plan({"action": "limits", "limits": limits}), db, service)
    await confirm_plan(plan["id"], BY, db, service)
    await _settle()
    db.expire_all()
    saved = await db.get(MLPromoListingLimitsORM, MLB)
    assert saved is not None and saved.discount_pct == 20 and saved.updated_by == USER
    assert writes == []


async def test_a_new_plan_replaces_the_open_one(db: AsyncSession) -> None:
    service, _ = _service([])
    step = {"action": "leave"}
    first = await prepare_plan(_plan(step), db, service)
    second = await prepare_plan(_plan(step), db, service)
    states = {p["id"]: p["status"] for p in await list_plans(ME, 20, db)}
    assert states == {first["id"]: "cancelled", second["id"]: "draft"}


async def test_a_restart_waits_for_the_user_and_an_old_plan_expires(db: AsyncSession) -> None:
    service, _ = _service([])
    plan = await prepare_plan(_plan({"action": "leave"}), db, service)
    mine = MLPromoPlanORM.id == plan["id"]
    await db.execute(update(MLPromoPlanORM).where(mine).values(status="running"))
    await db.commit()
    await runner.mark_interrupted_plans()
    assert (await get_plan(plan["id"], db))["status"] == "interrupted"
    old = datetime.now(UTC) - timedelta(hours=25)
    await db.execute(update(MLPromoPlanORM).where(mine).values(created_at=old))
    await db.commit()
    assert (await get_plan(plan["id"], db))["status"] == "expired"
    with pytest.raises(HTTPException, match="venceu"):
        await confirm_plan(plan["id"], BY, db, service)


async def test_cancelling_stops_what_was_not_sent(db: AsyncSession) -> None:
    service, writes = _service([])
    plan = await prepare_plan(_plan({"action": "leave"}), db, service)
    await db.execute(
        update(MLPromoPlanORM).where(MLPromoPlanORM.id == plan["id"]).values(status="running")
    )
    await db.commit()
    await cancel_plan(plan["id"], BY, db)
    await runner.run_plan(plan["id"], service)
    after = await get_plan(plan["id"], db)
    assert after["status"] == "cancelled" and writes == []


async def test_says_why_nothing_can_change(db: AsyncSession) -> None:
    service, _ = _service([])
    with pytest.raises(HTTPException) as refused:
        await prepare_plan(
            _plan(
                {"action": "enter", "promo_id": "NOPE"},
                {"action": "leave", "listings": {"skus": ["X-1"]}},
            ),
            db,
            service,
        )
    assert refused.value.detail["not_found"] == ["X-1"]  # type: ignore[index]
    assert list(refused.value.detail["reasons"].values()) == [1]  # type: ignore[index]
