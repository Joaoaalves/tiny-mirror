"""The promotions screen against a real Postgres. Nothing here talks to Mercado Livre."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from fastapi import HTTPException
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.routers.ml_promo_board import (
    DismissalIn,
    LimitsIn,
    ResetLimitsIn,
    dismiss_proposal,
    list_listings,
    preview_rules,
    price_at_discount,
    reset_limits,
    restore_proposal,
    save_limits,
)
from tiny_mirror.api.routers.ml_promo_overview import promotion_history
from tiny_mirror.api.routers.ml_promo_rules import MarginRulesIn, PromoRulesIn, save_margin_rules
from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.exceptions import PromoMarginError
from tiny_mirror.infrastructure.orm.models import (
    MLCostsSnapshotORM,
    MLListingORM,
    MLPromoActionORM,
    MLPromoListingLimitsORM,
    MLPromoMarginRulesORM,
    MLPromoSuggestionDismissalORM,
    MLPromotionORM,
    MLSalesDailyORM,
)
from tiny_mirror.services.promo_margin_service import ensure_min_margin

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]

MLB = "MLBTEST-BOARD"
SKU = "SKU-TEST-BOARD"
USER = "e2e-board"
NOW = datetime.now(UTC)
RULES: dict[str, Any] = {
    "min_margin_pct": "10",
    "burn_off_min_margin_pct": None,
    "discount_pct": "30",
    "max_discount_pct": "35",
}


def _promo(key: str, status: str, price: str, **changes: Any) -> MLPromotionORM:
    values: dict[str, Any] = {
        "mlb_id": MLB,
        "sku": SKU,
        "promo_key": key,
        "promotion_id": key,
        "promotion_type": "SMART",
        "name": f"Campanha {key}",
        "status": status,
        "price": Decimal(price),
        "original_price": Decimal("100"),
        "meli_percentage": Decimal("0"),
        "raw": {"status": status},
        "start_date": NOW - timedelta(days=1),
        "finish_date": NOW + timedelta(days=5),
    }
    return MLPromotionORM(**(values | changes))


@pytest_asyncio.fixture
async def session(live_db: None) -> AsyncIterator[AsyncSession]:
    async with AsyncSessionLocal() as db:
        await _clean(db)
        db.add(
            MLListingORM(
                mlb_id=MLB,
                sku=SKU,
                title="Kit 7 caixas",
                status="active",
                price=Decimal("100"),
                available_quantity=20,
                synced_at=NOW,
            )
        )
        db.add(
            MLCostsSnapshotORM(
                mlb_id=MLB,
                sku=SKU,
                base_cost=Decimal("40"),
                commission_pct=Decimal("10"),
                list_price=Decimal("100"),
                freight_bands=[{"min": 0, "max": None, "cost": 5}],
            )
        )
        db.add_all(
            [
                _promo("P-ON", "started", "90"),
                _promo("P-OFFER", "candidate", "72"),
                _promo("P-DEEP", "candidate", "66"),
                _promo("P-SOON", "pending", "85", start_date=NOW + timedelta(days=2)),
            ]
        )
        db.add(MLSalesDailyORM(mlb_id=MLB, sku=SKU, sale_date=date.today(), qty=3))
        await db.commit()
        yield db
        await db.rollback()
        await _clean(db)


async def _clean(db: AsyncSession) -> None:
    for model in (
        MLCostsSnapshotORM,
        MLPromotionORM,
        MLSalesDailyORM,
        MLPromoListingLimitsORM,
        MLPromoSuggestionDismissalORM,
        MLPromoActionORM,
        MLListingORM,
    ):
        await db.execute(delete(model).where(model.mlb_id == MLB))  # type: ignore[attr-defined]
    await db.execute(delete(MLPromoMarginRulesORM).where(MLPromoMarginRulesORM.created_by == USER))
    await db.commit()


async def _save_rules(db: AsyncSession, **changes: Any) -> None:
    await save_margin_rules(MarginRulesIn(**(RULES | changes), decided_by=USER), db)


async def _mine(db: AsyncSession) -> dict[str, Any]:
    [row] = [r for r in (await list_listings(db))["listings"] if r["mlb_id"] == MLB]
    return row


async def test_a_listing_brings_all_its_promotions(session: AsyncSession) -> None:
    await _save_rules(session)
    row = await _mine(session)
    assert [p["promo"]["id"] for p in row["active"]] == ["P-ON"]
    assert row["proposal"]["promo"]["id"] == "P-OFFER"
    assert [o["promo"]["id"] for o in row["offers"]] == ["P-DEEP"]
    assert [s["promo"]["id"] for s in row["scheduled"]] == ["P-SOON"]
    # 72 - 40 cost - 7.20 commission - 8.28 tax - 5 freight
    assert row["proposal"]["line"]["margin"] == Decimal("11.52")


async def test_limits_of_one_listing_change_only_what_is_proposed_for_it(
    session: AsyncSession,
) -> None:
    await _save_rules(session)
    own = LimitsIn(discount_pct="34", max_discount_pct="34", min_margin_pct="5", decided_by=USER)
    await save_limits(MLB, own, session)
    await save_limits(MLB, own, session)
    row = await _mine(session)
    assert row["limits"]["is_own"] and row["proposal"]["promo"]["id"] == "P-DEEP"

    await reset_limits(MLB, ResetLimitsIn(decided_by=USER), session)
    row = await _mine(session)
    assert not row["limits"]["is_own"] and row["proposal"]["promo"]["id"] == "P-OFFER"


async def test_the_write_guard_follows_the_limit_of_the_listing(session: AsyncSession) -> None:
    await _save_rules(session, min_margin_pct="20")
    write = {"mlb_id": MLB, "promo_type": "SMART", "promo_id": "P-OFFER"}
    with pytest.raises(PromoMarginError):
        await ensure_min_margin(session, **write)
    own = LimitsIn(discount_pct="30", max_discount_pct="30", min_margin_pct="10", decided_by=USER)
    await save_limits(MLB, own, session)
    await ensure_min_margin(session, **write)


async def test_unknown_listing_has_no_limits(session: AsyncSession) -> None:
    body = LimitsIn(discount_pct="30", max_discount_pct="30", min_margin_pct="10", decided_by=USER)
    with pytest.raises(HTTPException):
        await save_limits("MLBTEST-NONE", body, session)


async def test_price_and_margin_at_each_discount(session: AsyncSession) -> None:
    usual, deepest = await price_at_discount(MLB, [Decimal(30), Decimal(35)], session)
    assert (usual["price"], usual["margin"]) == (Decimal("70.00"), Decimal("9.95"))
    assert deepest["price"] == Decimal("65.00")


async def test_dismissed_proposal_goes_away_and_can_come_back(session: AsyncSession) -> None:
    await _save_rules(session)
    body = DismissalIn(mlb_id=MLB, kind="enter", decided_by=USER)
    await dismiss_proposal(body, session)
    await dismiss_proposal(body, session)
    assert (await _mine(session))["proposal"] is None
    await restore_proposal(body, session)
    assert (await _mine(session))["proposal"] is not None


async def test_preview_counts_without_saving(session: AsyncSession) -> None:
    await _save_rules(session)
    saved = select(func.count()).select_from(MLPromoMarginRulesORM)
    before = await session.scalar(saved)
    loose = await preview_rules(PromoRulesIn(**RULES), session)
    strict = await preview_rules(PromoRulesIn(**(RULES | {"min_margin_pct": "60"})), session)
    assert strict["to_approve"] < loose["to_approve"]
    assert await session.scalar(saved) == before


@pytest.mark.parametrize(
    ("ml_status", "expected"), [("started", "confirmed"), ("candidate", "missing")]
)
async def test_history_says_whether_ml_really_enrolled_it(
    session: AsyncSession, ml_status: str, expected: str
) -> None:
    promo = await session.scalar(
        select(MLPromotionORM).where(
            MLPromotionORM.mlb_id == MLB, MLPromotionORM.promo_key == "P-OFFER"
        )
    )
    assert promo is not None
    # Our mark says it is running; only the raw answer of ML counts.
    promo.status, promo.raw, promo.last_seen_at = "started", {"status": ml_status}, NOW
    session.add(
        MLPromoActionORM(
            sku=SKU,
            mlb_id=MLB,
            action="enroll_offer",
            promo_type="SMART",
            promo_id="P-OFFER",
            reason="",
            dry_run=False,
            at=NOW - timedelta(hours=5),
        )
    )
    await session.commit()
    [entry] = [e for e in await promotion_history(200, session) if e["mlb_id"] == MLB]
    assert entry["confirmation"] == expected
    # ML sets the price of this one, so the history takes it from the mirror.
    assert entry["price_after"] == Decimal("72.00")
