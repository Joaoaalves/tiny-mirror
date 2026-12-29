"""Margin rules against a real Postgres. Nothing here talks to Mercado Livre."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.routers.ml_promo_rules import (
    MarginRulesIn,
    get_margin_rules,
    save_margin_rules,
)
from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.exceptions import PromoMarginError
from tiny_mirror.infrastructure.orm.models import (
    MLCostsSnapshotORM,
    MLListingORM,
    MLPanelPromoORM,
    MLPromoMarginRulesORM,
    MLPromotionORM,
    ProductORM,
)
from tiny_mirror.services.promo_margin_service import ensure_min_margin, offer_terms, promo_margin

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]

MLB = "MLBTEST-MARGIN"
TWIN = "MLBTEST-TWIN"
SKU = "SKU-TEST-MARGIN"
TINY_ID = 999_000_111
USER = "e2e-margin"
NOW = datetime.now(UTC)


@pytest_asyncio.fixture
async def session(live_db: None) -> AsyncIterator[AsyncSession]:
    async with AsyncSessionLocal() as db:
        await _clean(db)
        db.add_all(
            [
                ProductORM(
                    tiny_id=TINY_ID,
                    sku=SKU,
                    description="Teste",
                    type="S",
                    situation="A",
                    prices={},
                    synced_at=NOW,
                    manual_status="normal",
                ),
                MLListingORM(
                    mlb_id=MLB, sku=SKU, status="active", linked_mlb_ids=[TWIN], synced_at=NOW
                ),
                MLCostsSnapshotORM(
                    mlb_id=MLB,
                    sku=SKU,
                    base_cost=Decimal("40"),
                    commission_pct=Decimal("10"),
                    list_price=Decimal("100"),
                    freight_bands=[{"min": 0, "max": None, "cost": 5}],
                ),
            ]
        )
        await db.commit()
        yield db
        await db.rollback()
        await _clean(db)


async def _clean(db: AsyncSession) -> None:
    for model, column, values in (
        (MLPromotionORM, MLPromotionORM.mlb_id, [MLB]),
        (MLPanelPromoORM, MLPanelPromoORM.mlb_id, [MLB, TWIN]),
        (MLCostsSnapshotORM, MLCostsSnapshotORM.mlb_id, [MLB]),
        (MLListingORM, MLListingORM.mlb_id, [MLB]),
        (ProductORM, ProductORM.tiny_id, [TINY_ID]),
        (MLPromoMarginRulesORM, MLPromoMarginRulesORM.created_by, [USER]),
    ):
        await db.execute(delete(model).where(column.in_(values)))
    await db.commit()


async def _add_offer(db: AsyncSession, **values: Any) -> None:
    db.add(
        MLPromotionORM(
            **{
                "mlb_id": MLB,
                "sku": SKU,
                "promo_key": "P-1",
                "promotion_id": "P-1",
                "promotion_type": "SMART",
                "status": "candidate",
                "price": Decimal("80"),
                "original_price": Decimal("100"),
                "meli_percentage": Decimal("5"),
                "raw": {},
                **values,
            }
        )
    )
    await db.commit()


async def _add_panel(db: AsyncSession, **values: Any) -> None:
    db.add(
        MLPanelPromoORM(
            **{
                "mlb_id": MLB,
                "promo_name": "Com redução de tarifas",
                "promo_id": "P-1",
                "final_price": Decimal("78"),
                "meli_reduction": Decimal("7"),
                "is_coupon": False,
                "scraped_at": NOW,
                **values,
            }
        )
    )
    await db.commit()


async def _save(db: AsyncSession, minimum: str | None, burn_off: str | None = None) -> None:
    await save_margin_rules(
        MarginRulesIn(min_margin_pct=minimum, burn_off_min_margin_pct=burn_off, decided_by=USER), db
    )


async def test_margin_counts_the_rebate_ml_pays(session: AsyncSession) -> None:
    await _add_offer(session)
    margin = await promo_margin(session, mlb_id=MLB, promo_type="SMART", promo_id="P-1")
    assert margin is not None
    # 80 + 5 de rebate - 40 custo - 8 comissão - 9,20 imposto - 5 frete
    assert (margin.price, margin.value, margin.pct) == (
        Decimal("80"),
        Decimal("22.80"),
        Decimal("28.50"),
    )


@pytest.mark.parametrize("panel_mlb", [MLB, TWIN])
async def test_fresh_panel_row_beats_the_api(session: AsyncSession, panel_mlb: str) -> None:
    await _add_offer(session)
    await _add_panel(session, mlb_id=panel_mlb)
    for promo_id in ("P-1", None):
        terms = await offer_terms(session, MLB, "SMART", promo_id)
        assert (terms.price, terms.rebate) == (Decimal("78"), Decimal("7"))


async def test_stale_panel_and_other_campaigns_are_ignored(session: AsyncSession) -> None:
    await _add_offer(session)
    await _add_offer(session, promo_key="P-2", promotion_id="P-2", price=Decimal("60"))
    await _add_panel(session, scraped_at=NOW - timedelta(hours=25))
    await _add_panel(session, promo_id="P-3", final_price=Decimal("50"))
    terms = await offer_terms(session, MLB, "SMART", "P-1")
    assert (terms.price, terms.rebate) == (Decimal("80"), Decimal("5"))


async def test_unknown_offer_has_no_price(session: AsyncSession) -> None:
    terms = await offer_terms(session, MLB, "DEAL", "C-9")
    assert (terms.price, terms.rebate) == (None, Decimal(0))


async def test_rules_are_off_until_configured_and_keep_history(session: AsyncSession) -> None:
    price = {"mlb_id": MLB, "promo_type": "PRICE_DISCOUNT", "price": Decimal("50")}
    if (await get_margin_rules(session)).min_margin_pct is None:
        await ensure_min_margin(session, **price)

    await _save(session, "10", "-40")
    with pytest.raises(PromoMarginError):
        await ensure_min_margin(session, **price)
    await ensure_min_margin(session, **price, is_confirmed=True)

    product = await session.get(ProductORM, TINY_ID)
    assert product is not None
    product.manual_status = "queima"
    await session.commit()
    await ensure_min_margin(session, **price)

    await _save(session, None)
    current = await get_margin_rules(session)
    assert (current.min_margin_pct, current.created_by) == (None, USER)
    saved = await session.scalar(
        select(func.count()).where(MLPromoMarginRulesORM.created_by == USER)
    )
    assert saved == 2


async def test_listing_without_cost_is_refused(session: AsyncSession) -> None:
    await _save(session, "10")
    await session.execute(delete(MLCostsSnapshotORM).where(MLCostsSnapshotORM.mlb_id == MLB))
    await session.commit()
    with pytest.raises(PromoMarginError) as error:
        await ensure_min_margin(
            session, mlb_id=MLB, promo_type="PRICE_DISCOUNT", price=Decimal("90")
        )
    assert error.value.details["margin_pct"] is None
