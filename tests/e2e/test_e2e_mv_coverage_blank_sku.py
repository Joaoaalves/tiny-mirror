"""E2E: mv_coverage (v20) keeps refreshing when products have no SKU.

Reproduces the freeze of 2026-12-03: after ``blank_sku_unique_indexes`` two
active products could both mirror as ``sku = ''`` and every
``REFRESH MATERIALIZED VIEW CONCURRENTLY mv_coverage`` failed on the unique
``mv_coverage_sku`` index, freezing the stock in Reposição and SKUs. With v20
the refresh succeeds, the blank rows stay out of the view and a real SKU
added in the same window shows up.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy import delete, text

from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.infrastructure.orm.models import ProductORM, StockORM

pytestmark = pytest.mark.e2e

_BLANK_IDS = (999_000_311, 999_000_312)
_REAL_ID = 999_000_313
_REAL_SKU = "E2EBLANK-REAL-SKU"
_ALL_IDS = (*_BLANK_IDS, _REAL_ID)


def _rows(tiny_id: int, sku: str) -> tuple[ProductORM, StockORM]:
    now = datetime.now(UTC)
    product = ProductORM(
        tiny_id=tiny_id,
        sku=sku,
        description="e2e mv_coverage blank-sku fixture",
        type="S",
        situation="A",
        prices={},
        synced_at=now,
    )
    stock = StockORM(
        product_tiny_id=tiny_id,
        sku=sku,
        balance=Decimal(5),
        reserved=Decimal(0),
        available=Decimal(5),
        synced_at=now,
    )
    return product, stock


async def _cleanup() -> None:
    async with AsyncSessionLocal() as session:
        await session.execute(delete(StockORM).where(StockORM.product_tiny_id.in_(_ALL_IDS)))
        await session.execute(delete(ProductORM).where(ProductORM.tiny_id.in_(_ALL_IDS)))
        await session.commit()
        await session.execute(text("REFRESH MATERIALIZED VIEW mv_coverage"))
        await session.commit()


@pytest_asyncio.fixture
async def blank_sku_products(live_db: None) -> AsyncIterator[None]:
    async with AsyncSessionLocal() as session:
        pairs = [_rows(tiny_id, "") for tiny_id in _BLANK_IDS] + [_rows(_REAL_ID, _REAL_SKU)]
        session.add_all([product for product, _ in pairs])
        await session.flush()
        session.add_all([stock for _, stock in pairs])
        await session.commit()
    try:
        yield
    finally:
        await _cleanup()


async def test_concurrent_refresh_survives_products_without_sku(
    blank_sku_products: None,
) -> None:
    async with AsyncSessionLocal() as session:
        await session.execute(text("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_coverage"))
        await session.commit()
        blank = (
            await session.execute(text("SELECT count(*) FROM mv_coverage WHERE sku = ''"))
        ).scalar_one()
        real = (
            await session.execute(
                text("SELECT count(*) FROM mv_coverage WHERE sku = :sku"), {"sku": _REAL_SKU}
            )
        ).scalar_one()

    assert blank == 0
    assert real == 1
