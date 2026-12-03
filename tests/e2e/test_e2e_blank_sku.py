"""E2E: products and stock rows without a SKU no longer collide (alembic
``blank_sku_unique_indexes``).

Reproduces the nightly DLQ of 2026-12-02: two active Tiny products with no
code both mirror as ``sku = ''``. After the migration both rows (and their
stock rows) persist, while a repeated real SKU is still rejected. Everything
runs in one transaction that is rolled back.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from sqlalchemy.exc import IntegrityError

from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.infrastructure.orm.models import ProductORM, StockORM

pytestmark = pytest.mark.e2e

_BLANK_IDS = (999_000_301, 999_000_302)
_DUPLICATE_IDS = (999_000_303, 999_000_304)


def _product(tiny_id: int, sku: str) -> ProductORM:
    return ProductORM(
        tiny_id=tiny_id,
        sku=sku,
        description="e2e blank-sku fixture",
        type="S",
        situation="A",
        prices={},
        synced_at=datetime.now(UTC),
    )


def _stock(tiny_id: int, sku: str) -> StockORM:
    return StockORM(
        product_tiny_id=tiny_id,
        sku=sku,
        balance=Decimal(0),
        reserved=Decimal(0),
        available=Decimal(0),
        synced_at=datetime.now(UTC),
    )


@pytest.mark.asyncio
async def test_two_products_without_sku_coexist(live_db: None) -> None:
    async with AsyncSessionLocal() as session:
        try:
            session.add_all([_product(tiny_id, "") for tiny_id in _BLANK_IDS])
            await session.flush()
            session.add_all([_stock(tiny_id, "") for tiny_id in _BLANK_IDS])
            await session.flush()
        finally:
            await session.rollback()


@pytest.mark.asyncio
async def test_repeated_real_sku_is_still_rejected(live_db: None) -> None:
    async with AsyncSessionLocal() as session:
        try:
            session.add_all([_product(tiny_id, "E2E-DUP-SKU") for tiny_id in _DUPLICATE_IDS])
            with pytest.raises(IntegrityError, match="uq_products_sku"):
                await session.flush()
        finally:
            await session.rollback()
