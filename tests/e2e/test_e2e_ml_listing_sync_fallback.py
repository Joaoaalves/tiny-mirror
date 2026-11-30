"""Live check: listings survive a failing ML multiget.

On 2026-11-30 ``GET /items?ids=`` answered 403 ResourceDeprecated for part of
the batches and the sync dropped 104 of 704 listings (ml_listings is replaced
wholesale). The sync now fetches a failed batch item by item. This runs the
real service + repository against Postgres with a stubbed ML client whose
multiget always fails, then reads ml_listings back.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import text

from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.services.ml_listing_sync_service import MLListingSyncService

pytestmark = pytest.mark.e2e


def _item(mlb_id: str, sku: str) -> dict[str, Any]:
    return {
        "id": mlb_id,
        "status": "active",
        "attributes": [{"id": "SELLER_SKU", "value_name": sku}],
        "shipping": {"logistic_type": "fulfillment"},
        "price": 457,
        "title": "E2E listing",
    }


@pytest.mark.asyncio
async def test_failed_multiget_batch_is_fetched_item_by_item(live_db: None) -> None:
    ids = ["MLB9999999911", "MLB9999999912"]
    client = AsyncMock()
    client.list_all_item_ids = AsyncMock(return_value=(ids, 2, None))
    client.batch_get_items = AsyncMock(side_effect=Exception("ML API error: 403"))
    client.get_item = AsyncMock(side_effect=[_item(ids[0], "E2E-A"), _item(ids[1], "E2E-B")])
    async with AsyncSessionLocal() as session:
        snapshot = (await session.execute(text("SELECT count(*) FROM ml_listings"))).scalar()
    if snapshot:
        pytest.skip("ml_listings has data; the sync replaces the whole table")

    service = MLListingSyncService(client)
    service_log = AsyncMock()
    try:
        with patch(
            "tiny_mirror.services.ml_listing_sync_service.SyncLogRepository",
            return_value=service_log,
        ):
            await service.run_sync(sync_log_id=0)
        async with AsyncSessionLocal() as session:
            stored = (
                await session.execute(
                    text("SELECT mlb_id, sku FROM ml_listings WHERE mlb_id = ANY(:ids) ORDER BY 1"),
                    {"ids": ids},
                )
            ).all()
    finally:
        async with AsyncSessionLocal() as session:
            await session.execute(
                text("DELETE FROM ml_listings WHERE mlb_id = ANY(:ids)"), {"ids": ids}
            )
            await session.commit()
    assert [(r.mlb_id, r.sku) for r in stored] == [(ids[0], "E2E-A"), (ids[1], "E2E-B")]
    service_log.update_sync_log_complete.assert_awaited_once_with(
        0, items_processed=2, items_failed=0
    )
