from __future__ import annotations

from typing import Any

import httpx
import pytest

from tiny_mirror.services.flex_fee_calibration_service import (
    FlexFeeCalibrationService,
    keep_previous_bands,
)

pytestmark = pytest.mark.unit

ATTRIBUTES = [
    {"id": "SELLER_PACKAGE_HEIGHT", "value_name": "10 cm"},
    {"id": "SELLER_PACKAGE_WIDTH", "value_name": "20 cm"},
    {"id": "SELLER_PACKAGE_LENGTH", "value_name": "30 cm"},
    {"id": "SELLER_PACKAGE_WEIGHT", "value_name": "500 g"},
]
EXPECTED = {"cat": "MLB1", "lt": "gold_pro", "dims": "10x20x30,500"}
COMMISSION = [{"min": 0, "max": None, "pct": 16.5}]
FREIGHT = [{"min": 0, "max": None, "cost": 11.75}]


class _Token:
    async def get_valid_access_token(self) -> str:
        return "token"


def _body(mlb: str) -> dict[str, Any]:
    return {
        "id": mlb,
        "category_id": "MLB1",
        "listing_type_id": "gold_pro",
        "attributes": ATTRIBUTES,
    }


async def _read_meta(handler: Any, mlbs: list[str]) -> dict[str, dict[str, Any]]:
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        return await FlexFeeCalibrationService(_Token(), client, "1")._item_meta(mlbs)


async def test_item_meta_reads_the_bulk_endpoint() -> None:
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        ids = request.url.params["ids"].split(",")
        return httpx.Response(200, json=[{"status_code": 200, "body": _body(i)} for i in ids])

    mlbs = [f"MLB{n}" for n in range(25)]
    meta = await _read_meta(handler, mlbs)

    assert paths == ["/items/bulk", "/items/bulk"]
    assert meta == dict.fromkeys(mlbs, EXPECTED)


async def test_item_meta_reads_one_by_one_when_bulk_is_gone() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/items/bulk":
            return httpx.Response(410)
        return httpx.Response(200, json=_body(request.url.path.rsplit("/", 1)[1]))

    assert await _read_meta(handler, ["MLB1", "MLB2"]) == {"MLB1": EXPECTED, "MLB2": EXPECTED}


async def test_item_meta_rereads_entries_without_attributes() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/items/bulk":
            return httpx.Response(200, json=[{"status_code": 200, "body": {"id": "MLB1"}}])
        return httpx.Response(200, json=_body("MLB1"))

    assert await _read_meta(handler, ["MLB1"]) == {"MLB1": EXPECTED}


def _row(mlb: str, commission: Any = None, freight: Any = None) -> dict[str, Any]:
    return {"mlb_id": mlb, "commission_bands": commission, "freight_bands": freight}


def test_failed_run_keeps_the_stored_bands() -> None:
    values = [_row("MLB1")]
    previous = {"MLB1": _row("MLB1", COMMISSION, FREIGHT), "MLB2": _row("MLB2", COMMISSION)}

    assert keep_previous_bands(values, previous, {"MLB2"}) == 2
    assert values == [_row("MLB1", COMMISSION, FREIGHT), _row("MLB2", COMMISSION)]


def test_new_bands_win_and_inactive_listings_are_dropped() -> None:
    fresh = [{"min": 0, "max": None, "pct": 12.0}]
    values = [_row("MLB1", fresh, FREIGHT)]
    previous = {"MLB1": _row("MLB1", COMMISSION, FREIGHT), "MLB9": _row("MLB9", COMMISSION)}

    assert keep_previous_bands(values, previous, {"MLB1"}) == 0
    assert values == [_row("MLB1", fresh, FREIGHT)]
