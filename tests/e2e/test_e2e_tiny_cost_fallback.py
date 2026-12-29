"""Cost fallback from Tiny against a real Postgres, with the sheet's answer simulated."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.infrastructure.orm.models import (
    MLCostsSnapshotORM,
    MLFlexFeeCalibrationORM,
    MLListingORM,
    ProductORM,
)
from tiny_mirror.services.cost_refresh_service import refresh_all_from_bulk
from tiny_mirror.services.promo_margin_service import promo_margin

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]

ON_SHEET = "MLB9990000001"
OFF_SHEET = "MLB9990000002"
WITHOUT_COST = "MLB9990000003"
MLBS = [ON_SHEET, OFF_SHEET, WITHOUT_COST]
NOW = datetime.now(UTC)
FEES = [{"min": 0, "max": None, "pct": 14}]
FREIGHT = [{"min": 0, "max": None, "cost": 20}]


@pytest_asyncio.fixture
async def session(live_db: None) -> AsyncIterator[AsyncSession]:
    async with AsyncSessionLocal() as db:
        await _clean(db)
        for index, (mlb_id, cost) in enumerate(zip(MLBS, ["142.99", "95.99", "0"], strict=True)):
            sku = f"SKU-{mlb_id}"
            db.add_all(
                [
                    ProductORM(
                        tiny_id=999_000_200 + index,
                        sku=sku,
                        description="Teste",
                        type="S",
                        situation="A",
                        prices={"cost_price": float(cost)},
                        synced_at=NOW,
                    ),
                    MLListingORM(
                        mlb_id=mlb_id,
                        sku=sku,
                        status="active",
                        logistic_type="cross_docking",
                        price=Decimal("207"),
                        synced_at=NOW,
                    ),
                    MLFlexFeeCalibrationORM(
                        mlb_id=mlb_id, sku=sku, commission_bands=FEES, freight_bands=FREIGHT
                    ),
                ]
            )
        await db.commit()
        yield db
        await db.rollback()
        await _clean(db)


async def _clean(db: AsyncSession) -> None:
    for model in (MLCostsSnapshotORM, MLFlexFeeCalibrationORM, MLListingORM):
        await db.execute(delete(model).where(model.mlb_id.in_(MLBS)))
    await db.execute(delete(ProductORM).where(ProductORM.sku.in_([f"SKU-{m}" for m in MLBS])))
    await db.commit()


async def test_listings_without_sheet_cost_get_a_margin(session: AsyncSession) -> None:
    row = {
        "sku": f"SKU-{ON_SHEET}",
        "active": True,
        "baseCost": 0.5,
        "commissionPct": 14,
        "listPrice": 419.86,
        "freightBands": FREIGHT,
    }
    gas = MagicMock(costs_all=AsyncMock(return_value={"items": {ON_SHEET: row}}))
    await refresh_all_from_bulk(session, gas)

    costs = {
        snap.mlb_id: snap.base_cost
        for snap in await session.scalars(
            select(MLCostsSnapshotORM).where(MLCostsSnapshotORM.mlb_id.in_(MLBS))
        )
    }
    assert costs == {ON_SHEET: Decimal("143.49"), OFF_SHEET: Decimal("96.49")}
    margin = await promo_margin(
        session, mlb_id=OFF_SHEET, promo_type="PRICE_DISCOUNT", price=Decimal("200")
    )
    assert margin is not None
    # 200 - 96,49 custo - 28 comissão - 23 imposto - 20 frete
    assert margin.value == Decimal("32.51")
