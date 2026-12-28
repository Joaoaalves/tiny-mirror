"""Reading a listing's promotions: a failed read is never "no promotions"."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from tiny_mirror.api.error_handlers import register_error_handlers
from tiny_mirror.exceptions import MLPromotionsReadError
from tiny_mirror.services import ml_promotion_service as module
from tiny_mirror.services.cap_recompute_service import _fetch_active_baseline_for_mlb
from tiny_mirror.services.ml_promotion_service import MLPromotionService
from tiny_mirror.services.promotion_mirror_service import PromotionMirrorService

pytestmark = [pytest.mark.unit, pytest.mark.asyncio]

CAPACITY = "The request could not be completed due to internal capacity constraints."
PROMOS = [{"id": "C-MLB1", "type": "SELLER_CAMPAIGN", "status": "started", "price": 10}]


@pytest.fixture(autouse=True)
def sleep(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    fake = AsyncMock()
    monkeypatch.setattr(module.asyncio, "sleep", fake)
    return fake


def _service(*answers: httpx.Response | Exception) -> tuple[MLPromotionService, list[str]]:
    queue = list(answers)
    methods: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        methods.append(request.method)
        answer = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(answer, Exception):
            raise answer
        return httpx.Response(answer.status_code, content=answer.content, headers=answer.headers)

    tokens = MagicMock()
    tokens.get_valid_access_token = AsyncMock(return_value="old")
    tokens.handle_unauthorized = AsyncMock(return_value="new")
    client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    return MLPromotionService(token_service=tokens, http_client=client), methods


async def test_capacity_error_is_retried_until_ml_answers() -> None:
    service, calls = _service(httpx.Response(409, text=CAPACITY), httpx.Response(200, json=PROMOS))
    assert await service.fetch_eligible_promos("MLB1") == PROMOS
    assert len(calls) == 2


async def test_expired_token_is_refreshed_once() -> None:
    service, calls = _service(httpx.Response(401), httpx.Response(200, json=PROMOS))
    assert await service.fetch_eligible_promos("MLB1") == PROMOS
    assert len(calls) == 2


@pytest.mark.parametrize(
    ("answer", "calls_expected"),
    [
        (httpx.Response(409, text=CAPACITY), 3),
        (httpx.Response(503), 3),
        (httpx.ReadTimeout("slow"), 3),
        (httpx.Response(403, text="forbidden"), 1),
        (httpx.Response(400, text="something else"), 1),
        (httpx.Response(200, json={"unexpected": True}), 1),
    ],
)
async def test_unanswered_read_raises(
    answer: httpx.Response | Exception, calls_expected: int
) -> None:
    service, calls = _service(answer)
    with pytest.raises(MLPromotionsReadError):
        await service.fetch_eligible_promos("MLB1")
    assert len(calls) == calls_expected


@pytest.mark.parametrize(
    "answer",
    [
        httpx.Response(200, json=[]),
        httpx.Response(404, json={"error": "not_found"}),
        httpx.Response(400, json={"message": "Item status is not allowed (closed)"}),
    ],
)
async def test_definitive_answers_mean_no_promotions(answer: httpx.Response) -> None:
    service, calls = _service(answer)
    assert await service.fetch_eligible_promos("MLB1") == []
    assert len(calls) == 1


async def test_retry_waits_what_ml_asks(sleep: AsyncMock) -> None:
    service, _ = _service(
        httpx.Response(429, headers={"Retry-After": "7"}), httpx.Response(200, json=[])
    )
    await service.fetch_eligible_promos("MLB1")
    sleep.assert_awaited_once_with(7.0)


async def test_mirror_is_untouched_when_ml_does_not_answer() -> None:
    service, _ = _service(httpx.Response(409, text=CAPACITY))
    session = MagicMock(execute=AsyncMock(), commit=AsyncMock())
    with pytest.raises(MLPromotionsReadError):
        await PromotionMirrorService(service).sync_mlb(session, "MLB1", "SKU")
    session.execute.assert_not_called()
    session.commit.assert_not_called()


@pytest.mark.parametrize("operation", ["enroll_offer", "exit_offer"])
async def test_unread_offer_is_never_written(operation: str) -> None:
    service, methods = _service(httpx.Response(409, text=CAPACITY))
    result = await getattr(service, operation)(mlb_id="MLB1", promotion_type="SMART")
    assert result["status_code"] is None
    assert "não respondeu" in result["response"]
    assert set(methods) == {"GET"}


async def test_cap_baseline_does_not_mistake_failure_for_no_promotion() -> None:
    service, _ = _service(httpx.Response(409, text=CAPACITY))
    with pytest.raises(MLPromotionsReadError):
        await _fetch_active_baseline_for_mlb(service, "MLB1")


async def test_api_answers_503_when_ml_does_not() -> None:
    from fastapi import FastAPI

    app = FastAPI()
    register_error_handlers(app)

    @app.get("/x")
    async def _x() -> Any:
        raise MLPromotionsReadError("MLB1", status_code=409, reason=CAPACITY)

    transport: Callable[..., Any] = httpx.ASGITransport
    async with httpx.AsyncClient(transport=transport(app=app), base_url="http://t") as client:
        response = await client.get("/x")
    assert response.status_code == 503
    assert response.json()["error"] == "ml_unavailable"
