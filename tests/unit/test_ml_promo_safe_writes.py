"""Writes to Mercado Livre: no answer is never success, and only the requested
campaign is ever touched."""

from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from fastapi import HTTPException

from tiny_mirror.api.routers import ml_promotions as router
from tiny_mirror.services import ml_promotion_service as module
from tiny_mirror.services.ml_promotion_service import MLPromotionService, is_ml_accepted

pytestmark = [pytest.mark.unit, pytest.mark.asyncio]

CAMPAIGN = {"id": "C-1", "type": "SELLER_CAMPAIGN", "price": 50.0}


def _smart(campaign: str, status: str) -> dict[str, Any]:
    return {"id": campaign, "type": "SMART", "status": status, "ref_id": f"REF-{campaign}"}


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(module.asyncio, "sleep", AsyncMock())


def _service(
    promos: list[dict[str, Any]] | None, *, write: httpx.Response | Exception | None = None
) -> tuple[MLPromotionService, list[httpx.Request]]:
    writes: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=promos) if promos is not None else httpx.Response(409)
        writes.append(request)
        if isinstance(write, Exception):
            raise write
        return write or httpx.Response(201, json={})

    tokens = MagicMock()
    tokens.get_valid_access_token = AsyncMock(return_value="token")
    client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    return MLPromotionService(token_service=tokens, http_client=client), writes


@pytest.mark.parametrize(
    ("status_code", "accepted"), [(None, False), (200, True), (201, True), (400, False)]
)
async def test_only_an_answer_counts_as_accepted(status_code: int | None, accepted: bool) -> None:
    assert is_ml_accepted(status_code) is accepted


@pytest.mark.parametrize("status", ["started", "pending"])
async def test_unanswered_write_is_accepted_when_the_read_confirms_it(status: str) -> None:
    service, writes = _service([{**CAMPAIGN, "status": status}], write=httpx.ReadTimeout("slow"))
    result = await service.modify_promotion(
        mlb_id="MLB1", deal_price=50.0, promotion_id="C-1", promotion_type="SELLER_CAMPAIGN"
    )
    assert is_ml_accepted(result["status_code"])
    assert len(writes) == 1


@pytest.mark.parametrize(
    "promos",
    [
        None,
        [],
        [{**CAMPAIGN, "status": "candidate"}],
        [{**CAMPAIGN, "status": "started", "price": 60.0}],
        [{**CAMPAIGN, "id": "C-2", "status": "started"}],
    ],
)
async def test_unanswered_write_is_a_failure_when_not_confirmed(
    promos: list[dict[str, Any]] | None,
) -> None:
    service, _ = _service(promos, write=httpx.ReadTimeout("slow"))
    result = await service.modify_promotion(
        mlb_id="MLB1", deal_price=50.0, promotion_id="C-1", promotion_type="SELLER_CAMPAIGN"
    )
    assert result["status_code"] is None
    assert "não foi confirmada" in result["response"]


async def test_enroll_never_swaps_the_requested_campaign() -> None:
    service, writes = _service([_smart("P-2", "candidate"), _smart("P-3", "started")])
    result = await service.enroll_offer(mlb_id="MLB1", promotion_type="SMART", promotion_id="P-1")
    assert result["status_code"] is None
    assert writes == []


async def test_exit_never_borrows_another_campaign_offer() -> None:
    service, writes = _service([_smart("P-2", "started")])
    await service.exit_offer(mlb_id="MLB1", promotion_type="SMART", promotion_id="P-1")
    [request] = writes
    assert request.url.params["promotion_id"] == "P-1"
    assert "offer_id" not in request.url.params


@pytest.mark.parametrize(
    ("operation", "status"), [("enroll_offer", "candidate"), ("exit_offer", "started")]
)
async def test_ambiguous_campaign_is_refused(operation: str, status: str) -> None:
    service, writes = _service([_smart("P-1", status), _smart("P-2", status)])
    result = await getattr(service, operation)(mlb_id="MLB1", promotion_type="SMART")
    assert result["status_code"] is None
    assert "mais de uma" in result["response"]
    assert writes == []


async def test_reprice_stops_when_ml_does_not_answer_the_exit() -> None:
    service = MagicMock()
    service.exit_promotion = AsyncMock(return_value={"status_code": None, "response": "timeout"})
    service.create_price_discount = AsyncMock()
    session = MagicMock(get=AsyncMock(return_value=None), scalar=AsyncMock(return_value=None))
    with pytest.raises(HTTPException) as error:
        await router.reprice_listing(
            router.RepriceIn(mlb_id="MLB1", new_price=Decimal("10")), session, service
        )
    assert error.value.status_code == 502
    service.create_price_discount.assert_not_called()


async def test_create_discount_unanswered_is_not_recorded_as_active() -> None:
    service = MagicMock()
    service.create_price_discount = AsyncMock(return_value={"status_code": None, "response": "?"})
    session = MagicMock(
        get=AsyncMock(side_effect=[None, SimpleNamespace(status="active"), None]),
        scalar=AsyncMock(return_value=None),
        execute=AsyncMock(),
    )
    with pytest.raises(HTTPException) as error:
        await router.create_price_discount_direct(
            router.CreatePriceDiscountIn(mlb_id="MLB1", deal_price=Decimal("10")), session, service
        )
    assert error.value.status_code == 502
    session.add.assert_not_called()
    session.execute.assert_not_called()


async def _migrate(monkeypatch: pytest.MonkeyPatch, status_code: int | None) -> tuple[Any, Any]:
    redis = MagicMock()
    for command in ("hincrby", "hset", "expire", "rpush"):
        setattr(redis, command, AsyncMock())
    session = MagicMock(
        execute=AsyncMock(),
        scalar=AsyncMock(return_value="SKU-1"),
        flush=AsyncMock(),
        commit=AsyncMock(),
    )
    context = MagicMock(__aenter__=AsyncMock(return_value=session), __aexit__=AsyncMock())
    monkeypatch.setattr(router, "get_redis", lambda: redis)
    monkeypatch.setattr(router, "AsyncSessionLocal", lambda: context)
    service = MagicMock()
    service.modify_promotion = AsyncMock(
        return_value={"status_code": status_code, "response": "sem resposta"}
    )
    await router._run_campaign_migration(
        "op1", "C-JAN", [("MLB1", 49.9)], service, source="C-DEZ", decided_by="ana"
    )
    return redis, session


async def test_migration_records_each_enrollment(monkeypatch: pytest.MonkeyPatch) -> None:
    redis, session = await _migrate(monkeypatch, 201)
    redis.hincrby.assert_awaited_once_with("migrate:op1", "done", 1)
    [action] = [call.args[0] for call in session.add.call_args_list]
    assert (action.action, action.sku, action.promo_id) == ("migrate_campaign", "SKU-1", "C-JAN")
    assert (action.price_after, action.decided_by) == (Decimal("49.9"), "ana")


async def test_migration_without_answer_counts_as_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    redis, session = await _migrate(monkeypatch, None)
    redis.hincrby.assert_awaited_once_with("migrate:op1", "failed", 1)
    session.add.assert_not_called()
