"""Promotion mirror against a real Postgres, with ML's answers simulated."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.exceptions import MLPromotionsReadError
from tiny_mirror.infrastructure.orm.models import MLPromotionORM
from tiny_mirror.services.promotion_mirror_service import PromotionMirrorService

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]

MLB = "MLBTEST-MIRROR"
NOW = datetime.now(UTC)
CAMPAIGN = {"id": "C-1", "type": "SELLER_CAMPAIGN", "price": 50, "original_price": 80}


@pytest_asyncio.fixture
async def session(live_db: None) -> AsyncIterator[AsyncSession]:
    async with AsyncSessionLocal() as db:
        await _clean(db)
        yield db
        await db.rollback()
        await _clean(db)


async def _clean(db: AsyncSession) -> None:
    await db.execute(delete(MLPromotionORM).where(MLPromotionORM.mlb_id == MLB))
    await db.commit()


def _mirror(promos: list[dict[str, Any]] | Exception) -> PromotionMirrorService:
    ml = MagicMock()
    ml.fetch_eligible_promos = AsyncMock(
        side_effect=promos if isinstance(promos, Exception) else None,
        return_value=None if isinstance(promos, Exception) else promos,
    )
    ml.fetch_promotion_dates = AsyncMock(return_value=(None, None))
    return PromotionMirrorService(ml)


async def _enroll(db: AsyncSession, **values: Any) -> None:
    await db.execute(update(MLPromotionORM).where(MLPromotionORM.mlb_id == MLB).values(**values))
    await db.commit()


async def _rows(db: AsyncSession) -> list[MLPromotionORM]:
    db.expire_all()
    result = await db.scalars(select(MLPromotionORM).where(MLPromotionORM.mlb_id == MLB))
    return list(result)


async def test_failed_read_keeps_rows_and_empty_answer_removes_them(session: AsyncSession) -> None:
    await _mirror([{**CAMPAIGN, "status": "started"}]).sync_mlb(session, MLB, "SKU")
    with pytest.raises(MLPromotionsReadError):
        await _mirror(MLPromotionsReadError(MLB, status_code=409, reason="")).sync_mlb(
            session, MLB, "SKU"
        )
    assert len(await _rows(session)) == 1
    await _mirror([]).sync_mlb(session, MLB, "SKU")
    assert await _rows(session) == []


async def test_recent_enrollment_survives_ml_lag_but_not_forever(session: AsyncSession) -> None:
    candidate = {**CAMPAIGN, "status": "candidate", "price": 0}
    await _mirror([{**CAMPAIGN, "status": "started"}]).sync_mlb(session, MLB, "SKU")
    await _enroll(session, enrolled_at=NOW)
    await _mirror([candidate]).sync_mlb(session, MLB, "SKU")
    [row] = await _rows(session)
    assert (row.status, row.price) == ("started", Decimal("50.00"))

    await _mirror([]).sync_mlb(session, MLB, "SKU")
    assert len(await _rows(session)) == 1

    await _enroll(session, enrolled_at=NOW - timedelta(days=3))
    await _mirror([candidate]).sync_mlb(session, MLB, "SKU")
    [row] = await _rows(session)
    assert row.status == "candidate"

    await _enroll(session, last_seen_at=NOW - timedelta(days=3))
    await _mirror([]).sync_mlb(session, MLB, "SKU")
    assert await _rows(session) == []


async def test_panel_only_enrollment_is_not_removed(session: AsyncSession) -> None:
    await _mirror([{**CAMPAIGN, "status": "started"}]).sync_mlb(session, MLB, "SKU")
    long_ago = NOW - timedelta(days=9)
    await _enroll(session, enrolled_at=long_ago, last_seen_at=long_ago, raw={})
    await _mirror([]).sync_mlb(session, MLB, "SKU")
    assert len(await _rows(session)) == 1


async def test_missing_dates_do_not_erase_known_ones(session: AsyncSession) -> None:
    started = {**CAMPAIGN, "status": "started"}
    end = (NOW + timedelta(days=5)).isoformat()
    await _mirror([{**started, "start_date": NOW.isoformat(), "finish_date": end}]).sync_mlb(
        session, MLB, "SKU"
    )
    await _mirror([started]).sync_mlb(session, MLB, "SKU")
    [row] = await _rows(session)
    assert row.start_date is not None
    assert row.finish_date is not None


async def test_ended_enrollment_is_finished_and_can_come_back(session: AsyncSession) -> None:
    discount = {"type": "PRICE_DISCOUNT", "price": 50, "original_price": 80}
    await _mirror([{**discount, "status": "started"}]).sync_mlb(session, MLB, "SKU")
    await _enroll(
        session,
        enrolled_at=NOW - timedelta(days=20),
        last_seen_at=NOW - timedelta(days=3),
        finish_date=NOW - timedelta(hours=12),
    )
    mirror = _mirror([])
    await mirror.sync_mlb(session, MLB, "SKU")
    await mirror.finish_ended(session)
    assert [row.status for row in await _rows(session)] == ["started"]

    await _enroll(session, finish_date=NOW - timedelta(days=2))
    assert await mirror.finish_ended(session) >= 1
    await session.commit()
    await mirror.sync_mlb(session, MLB, "SKU")
    [row] = await _rows(session)
    assert (row.status, row.price) == ("finished", Decimal("50.00"))

    await _mirror([{**discount, "status": "candidate", "price": 0}]).sync_mlb(session, MLB, "SKU")
    [row] = await _rows(session)
    assert (row.status, row.enrolled_at, row.finish_date) == ("candidate", None, None)
