"""Unit tests for the ML token keepalive cron."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from tiny_mirror.scheduler.jobs import ml_token_keepalive_job

pytestmark = pytest.mark.unit


async def test_keepalive_calls_keep_fresh() -> None:
    service = MagicMock()
    service.keep_fresh = AsyncMock()

    await ml_token_keepalive_job(service)

    service.keep_fresh.assert_awaited_once()


async def test_keepalive_without_ml_integration_is_noop() -> None:
    await ml_token_keepalive_job(None)


async def test_keepalive_swallows_refresh_errors() -> None:
    service = MagicMock()
    service.keep_fresh = AsyncMock(side_effect=RuntimeError("ML down"))

    await ml_token_keepalive_job(service)

    service.keep_fresh.assert_awaited_once()
