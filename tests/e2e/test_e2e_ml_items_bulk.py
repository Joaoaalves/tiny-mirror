"""Live read of ``GET /items/bulk``, which replaced ML's retired multiget.

Skipped when ML_CLIENT_ID is not configured. Read-only on ML.
"""

from __future__ import annotations

import httpx
import pytest
from sqlalchemy import select

from tiny_mirror.config import settings
from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.infrastructure.external.mercadolivre_client import MercadoLivreAPIClient
from tiny_mirror.infrastructure.orm.models import MLListingORM
from tiny_mirror.redis_client import get_redis
from tiny_mirror.services.mercadolivre_token_service import MercadoLivreTokenService

pytestmark = pytest.mark.e2e


async def test_live_bulk_returns_the_same_item_as_the_single_read(
    live_db: None, live_redis: None
) -> None:
    if not settings.ml_client_id:
        pytest.skip("ML_CLIENT_ID not configured")
    async with AsyncSessionLocal() as session:
        mlb_id = await session.scalar(
            select(MLListingORM.mlb_id).where(MLListingORM.status == "active").limit(1)
        )
    if not mlb_id:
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
        client = MercadoLivreAPIClient(
            token_service=tokens, http_client=http, ml_user_id=settings.ml_user_id
        )
        bulk = await client.batch_get_items([mlb_id, "MLB1"])
        single = await client.get_item(mlb_id)

    assert [item["id"] for item in bulk] == [mlb_id]
    for field in ("status", "title", "inventory_id", "shipping", "variations"):
        assert bulk[0].get(field) == single.get(field)
