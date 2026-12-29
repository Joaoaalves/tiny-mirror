"""The individual discount has no id at ML, so the mirror is keyed by its type."""

from __future__ import annotations

from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.dialects import postgresql

from tiny_mirror.services.promotion_mirror_service import (
    INDIVIDUAL_DISCOUNT,
    mark_exited,
    mark_individual_discount_started,
)

pytestmark = pytest.mark.unit


def _session() -> MagicMock:
    session = MagicMock()
    session.execute = AsyncMock()
    session.commit = AsyncMock()
    return session


def _params(session: MagicMock) -> dict[str, object]:
    statement = session.execute.await_args.args[0]
    return dict(statement.compile(dialect=postgresql.dialect()).params)


async def test_started_discount_is_saved_under_its_type() -> None:
    session = _session()
    await mark_individual_discount_started(session, mlb_id="MLB1", sku="SKU", price=Decimal("70"))
    params = _params(session)
    assert params["promo_key"] == INDIVIDUAL_DISCOUNT
    assert params["status"] == "started"
    assert params["price"] == Decimal("70")
    session.commit.assert_not_awaited()


async def test_exit_targets_one_promotion_of_one_listing() -> None:
    session = _session()
    await mark_exited(session, mlb_id="MLB1", promo_key="C-1")
    params = _params(session)
    assert params["status"] == "candidate"
    assert {"MLB1", "C-1"} <= set(params.values())
    session.commit.assert_not_awaited()
