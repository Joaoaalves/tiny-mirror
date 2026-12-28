"""Live read of what the fee calibration needs: item data through
``GET /items/bulk`` and the commission edges from ``listing_prices``.

Skipped when ML_CLIENT_ID is not configured. Read-only on ML.
"""

from __future__ import annotations

import httpx
import pytest
from sqlalchemy import select

from tiny_mirror.config import settings
from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.infrastructure.orm.models import MLListingORM
from tiny_mirror.redis_client import get_redis
from tiny_mirror.services.flex_fee_calibration_service import FlexFeeCalibrationService
from tiny_mirror.services.mercadolivre_token_service import MercadoLivreTokenService

pytestmark = pytest.mark.e2e


async def test_live_calibration_reads_every_active_listing(live_db: None, live_redis: None) -> None:
    if not settings.ml_client_id:
        pytest.skip("ML_CLIENT_ID not configured")
    async with AsyncSessionLocal() as session:
        mlbs = list(
            await session.scalars(
                select(MLListingORM.mlb_id).where(MLListingORM.status == "active").limit(25)
            )
        )
    if not mlbs:
        pytest.skip("no active listing mirrored")

    async with httpx.AsyncClient(timeout=30.0) as http:
        tokens = MercadoLivreTokenService(
            session_factory=AsyncSessionLocal,
            redis_client=get_redis(),
            http_client=http,
            ml_client_id=settings.ml_client_id,
            ml_client_secret=settings.ml_client_secret,
            ml_initial_refresh_token=settings.ml_refresh_token,
        )
        await tokens.validate_on_startup()
        service = FlexFeeCalibrationService(tokens, http, settings.ml_user_id)
        meta = await service._item_meta(mlbs)

        assert set(meta) == set(mlbs)
        assert all(item["cat"] and item["lt"] for item in meta.values())

        cat, lt = meta[mlbs[0]]["cat"], meta[mlbs[0]]["lt"]
        for band in await service._commission_schedule(cat, lt) or []:
            assert await service._nominal_pct(max(band["min"], 12), cat, lt) == band["pct"]
            if band["max"] is not None:
                assert await service._nominal_pct(band["max"], cat, lt) == band["pct"]
