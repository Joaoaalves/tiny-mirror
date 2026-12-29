"""Promotion suggestions against a real Postgres. Nothing here talks to Mercado Livre."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.routers.ml_promo_overview import active_promotions, promotion_history
from tiny_mirror.api.routers.ml_promo_rules import (
    MarginRulesIn,
    PromoRulesIn,
    get_margin_rules,
    save_margin_rules,
)
from tiny_mirror.api.routers.ml_promo_suggestions import (
    DismissalIn,
    dismiss_suggestion,
    list_suggestions,
    preview_rules,
    restore_suggestion,
)
from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.infrastructure.orm.models import (
    MLCatalogStatusORM,
    MLCostsSnapshotORM,
    MLItemVisitsDailyORM,
    MLListingAdsCostORM,
    MLListingORM,
    MLPromoActionORM,
    MLPromoMarginRulesORM,
    MLPromoSuggestionDismissalORM,
    MLPromotionORM,
    MLSalesDailyORM,
)
from tiny_mirror.services.ads_cost_service import ads_cost_per_sale, sync_ads_costs
from tiny_mirror.services.ml_ads_service import MLAdsUpstreamError
from tiny_mirror.services.promo_margin_service import promo_margin

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]

CATALOG = "MLBTEST-SUG-CAT"
TWIN = "MLBTEST-SUG-TWIN"
SKU = "SKU-TEST-SUG"
USER = "e2e-suggestions"
NOW = datetime.now(UTC)


def _listing(mlb_id: str, twin: str) -> MLListingORM:
    return MLListingORM(
        mlb_id=mlb_id,
        sku=SKU,
        title="Lousa magnética",
        status="active",
        price=Decimal("100"),
        available_quantity=20,
        linked_mlb_ids=[twin],
        synced_at=NOW,
    )


def _costs(mlb_id: str) -> MLCostsSnapshotORM:
    return MLCostsSnapshotORM(
        mlb_id=mlb_id,
        sku=SKU,
        base_cost=Decimal("50"),
        commission_pct=Decimal("10"),
        list_price=Decimal("100"),
        freight_bands=[{"min": 0, "max": None, "cost": 5}],
    )


@pytest_asyncio.fixture
async def session(live_db: None) -> AsyncIterator[AsyncSession]:
    async with AsyncSessionLocal() as db:
        await _clean(db)
        db.add_all([_listing(CATALOG, TWIN), _listing(TWIN, CATALOG)])
        db.add_all([_costs(CATALOG), _costs(TWIN)])
        db.add_all(
            [
                MLCatalogStatusORM(
                    mlb_id=CATALOG,
                    sku=SKU,
                    catalog_listing=True,
                    status="competing",
                    price_to_win=Decimal("90"),
                    fetched_at=NOW,
                ),
                MLPromotionORM(
                    mlb_id=CATALOG,
                    sku=SKU,
                    promo_key="P-SUG",
                    promotion_id="P-SUG",
                    promotion_type="SMART",
                    name="Campanha",
                    status="candidate",
                    price=Decimal("88"),
                    original_price=Decimal("100"),
                    meli_percentage=Decimal("4"),
                    raw={},
                    start_date=NOW - timedelta(days=1),
                    finish_date=NOW + timedelta(days=5),
                ),
                MLSalesDailyORM(mlb_id=TWIN, sku=SKU, sale_date=date.today(), qty=7),
            ]
        )
        await db.commit()
        yield db
        await db.rollback()
        await _clean(db)


async def _clean(db: AsyncSession) -> None:
    for model in (
        MLCatalogStatusORM,
        MLCostsSnapshotORM,
        MLPromotionORM,
        MLSalesDailyORM,
        MLItemVisitsDailyORM,
        MLPromoSuggestionDismissalORM,
        MLPromoActionORM,
        MLListingAdsCostORM,
        MLListingORM,
    ):
        await db.execute(delete(model).where(model.mlb_id.in_([CATALOG, TWIN])))  # type: ignore[attr-defined]
    await db.execute(delete(MLPromoMarginRulesORM).where(MLPromoMarginRulesORM.created_by == USER))
    await db.commit()


async def _save(db: AsyncSession, **changes: Any) -> None:
    rules: dict[str, Any] = {"min_margin_pct": "10", "burn_off_min_margin_pct": "5"} | changes
    await save_margin_rules(MarginRulesIn(**rules, decided_by=USER), db)


async def _mine(db: AsyncSession) -> list[dict[str, Any]]:
    found = await list_suggestions(db)
    return [s for s in found["recommended"] + found["decisions"] if s["mlb_id"] in (CATALOG, TWIN)]


async def test_catalog_listing_and_its_twin_are_one_suggestion(session: AsyncSession) -> None:
    await _save(session)
    [suggestion] = await _mine(session)
    assert suggestion["mlb_id"] == CATALOG
    assert suggestion["reason"] == "dispute"
    assert suggestion["sold_30d"] == 7
    assert suggestion["promo"] == {"type": "SMART", "id": "P-SUG", "name": "Campanha"}
    # 88 + 4 from ML - 50 cost - 8.80 commission - 10.12 tax - 5 freight
    assert suggestion["result"]["margin"] == Decimal("18.08")


async def test_visits_of_both_twins_are_added_up(session: AsyncSession) -> None:
    await _save(session)
    session.add_all(
        [
            MLItemVisitsDailyORM(mlb_id=CATALOG, visit_date=date.today(), visits=30),
            MLItemVisitsDailyORM(mlb_id=TWIN, visit_date=date.today(), visits=12),
            MLItemVisitsDailyORM(
                mlb_id=TWIN, visit_date=date.today() - timedelta(days=40), visits=500
            ),
        ]
    )
    await session.commit()
    [suggestion] = await _mine(session)
    assert suggestion["visits_30d"] == 42


async def test_old_catalog_reading_says_nothing(session: AsyncSession) -> None:
    status = await session.get(MLCatalogStatusORM, CATALOG)
    assert status is not None
    status.status, status.winner_price = "winning", Decimal("100")
    offer = await session.scalar(select(MLPromotionORM).where(MLPromotionORM.mlb_id == CATALOG))
    assert offer is not None
    offer.status = "started"
    await session.commit()

    async def row() -> dict[str, Any]:
        [found] = [r for r in await active_promotions(session) if r["mlb_id"] == CATALOG]
        return found

    fresh = await row()
    assert (fresh["catalog_status"], fresh["winner_price"]) == ("winning", Decimal("100"))
    assert fresh["price_to_win"] is None
    status.fetched_at = NOW - timedelta(days=3)
    await session.commit()
    stale = await row()
    assert (stale["is_catalog"], stale["catalog_status"]) == (True, None)


async def test_preview_shows_the_effect_without_saving(session: AsyncSession) -> None:
    await _save(session)
    before = await session.scalar(select(func.count()).select_from(MLPromoMarginRulesORM))
    strict = await preview_rules(
        PromoRulesIn(min_margin_pct="60", burn_off_min_margin_pct=None), session
    )
    loose = await preview_rules(
        PromoRulesIn(min_margin_pct="10", burn_off_min_margin_pct=None), session
    )
    assert strict["recommended"] < loose["recommended"]
    assert await session.scalar(select(func.count()).select_from(MLPromoMarginRulesORM)) == before
    assert (await get_margin_rules(session)).min_margin_pct == Decimal("10.00")


async def test_saved_triggers_are_the_ones_in_force(session: AsyncSession) -> None:
    await _save(session, dispute_enabled=False, idle_days=45, min_stock=0)
    rules = await get_margin_rules(session)
    assert (rules.dispute_enabled, rules.idle_days, rules.min_stock) == (False, 45, 0)
    assert await _mine(session) == []


async def test_dismissed_suggestion_comes_back_after_a_month(session: AsyncSession) -> None:
    await _save(session)
    body = DismissalIn(mlb_id=CATALOG, reason="dispute", decided_by=USER)
    await dismiss_suggestion(body, session)
    await dismiss_suggestion(body, session)
    assert await _mine(session) == []

    dismissal = await session.get(MLPromoSuggestionDismissalORM, (CATALOG, "dispute"))
    assert dismissal is not None
    dismissal.dismissed_at = NOW - timedelta(days=31)
    await session.commit()
    assert len(await _mine(session)) == 1


async def test_restored_suggestion_is_back_right_away(session: AsyncSession) -> None:
    await _save(session)
    body = DismissalIn(mlb_id=CATALOG, reason="dispute", decided_by=USER)
    await dismiss_suggestion(body, session)
    await restore_suggestion(body, session)
    assert len(await _mine(session)) == 1


async def test_running_promotion_is_listed_with_its_margin(session: AsyncSession) -> None:
    offer = await session.scalar(select(MLPromotionORM).where(MLPromotionORM.mlb_id == CATALOG))
    assert offer is not None
    offer.status = "started"
    await session.commit()
    [row] = [r for r in await active_promotions(session) if r["mlb_id"] == CATALOG]
    assert row["promo"]["id"] == "P-SUG"
    assert row["result"]["margin"] == Decimal("18.08")
    assert row["sets_the_price"]


async def test_history_only_shows_what_reached_ml(session: AsyncSession) -> None:
    for action, dry_run in (("enroll_offer", False), ("enroll_offer", True), ("keep", False)):
        session.add(
            MLPromoActionORM(
                sku=SKU, mlb_id=CATALOG, action=action, promo_id="P-SUG", reason="", dry_run=dry_run
            )
        )
    await session.commit()
    [row] = [r for r in await promotion_history(200, session) if r["mlb_id"] == CATALOG]
    assert (row["action"], row["title"], row["promo_name"]) == (
        "enroll_offer",
        "Lousa magnética",
        "Campanha",
    )


async def test_ads_of_both_twins_are_split_over_the_sales_of_both(session: AsyncSession) -> None:
    window = {"date_from": date.today() - timedelta(days=29), "date_to": date.today()}
    session.add_all(
        [
            MLListingAdsCostORM(mlb_id=CATALOG, cost=Decimal("20"), **window),
            MLListingAdsCostORM(mlb_id=TWIN, cost=Decimal("8"), **window),
            MLSalesDailyORM(mlb_id=CATALOG, sku=SKU, sale_date=date.today(), qty=1),
            # Before the window: must not dilute the spend.
            MLSalesDailyORM(
                mlb_id=CATALOG, sku=SKU, sale_date=date.today() - timedelta(days=40), qty=50
            ),
        ]
    )
    await session.commit()
    assert await ads_cost_per_sale(session, [CATALOG, TWIN]) == {
        CATALOG: Decimal("3.50"),
        TWIN: Decimal("3.50"),
    }

    await _save(session)
    [suggestion] = await _mine(session)
    assert suggestion["result"]["ads"] == Decimal("3.50")
    assert suggestion["result"]["margin"] == Decimal("14.58")
    margin = await promo_margin(
        session, mlb_id=CATALOG, promo_type="SMART", promo_id="P-SUG", price=Decimal("88")
    )
    assert margin is not None and margin.value == Decimal("14.58")


async def test_ads_without_a_sale_charge_nobody(session: AsyncSession) -> None:
    await session.execute(delete(MLSalesDailyORM).where(MLSalesDailyORM.mlb_id == TWIN))
    session.add(
        MLListingAdsCostORM(
            mlb_id=CATALOG, cost=Decimal("20"), date_from=date.today(), date_to=date.today()
        )
    )
    await session.commit()
    assert await ads_cost_per_sale(session, [CATALOG]) == {}


async def test_sync_replaces_the_spend_and_a_failed_read_keeps_it(session: AsyncSession) -> None:
    ads = AsyncMock()
    ads.listing_costs.return_value = {CATALOG: Decimal("20"), TWIN: Decimal("8")}
    await sync_ads_costs(ads)
    ads.listing_costs.return_value = {CATALOG: Decimal("21")}
    await sync_ads_costs(ads)
    ads.listing_costs.side_effect = MLAdsUpstreamError("503")
    with pytest.raises(MLAdsUpstreamError):
        await sync_ads_costs(ads)

    [row] = await session.scalars(select(MLListingAdsCostORM))
    assert (row.mlb_id, row.cost) == (CATALOG, Decimal("21.00"))
    assert (row.date_to - row.date_from).days == 29
