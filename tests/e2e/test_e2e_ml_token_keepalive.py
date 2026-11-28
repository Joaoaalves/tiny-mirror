"""End-to-end coverage for the ML token keepalive.

Live Postgres + Redis: after keep_fresh the Redis cache holds the DB access
token with a TTL that ends before the token itself. Skipped when ML_CLIENT_ID
is not configured.
"""

from __future__ import annotations

from collections.abc import AsyncIterator

import httpx
import pytest
import pytest_asyncio

from tiny_mirror.config import settings
from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.infrastructure.repositories.ml_token_repository import MLTokenRepository
from tiny_mirror.redis_client import get_redis
from tiny_mirror.services.mercadolivre_token_service import MercadoLivreTokenService

pytestmark = pytest.mark.e2e


@pytest_asyncio.fixture
async def live_ml_tokens(
    live_db: None, live_redis: None
) -> AsyncIterator[MercadoLivreTokenService]:
    if not settings.ml_client_id:
        pytest.skip("ML_CLIENT_ID not configured")
    async with httpx.AsyncClient(timeout=30.0) as http:
        tokens = MercadoLivreTokenService(
            session_factory=AsyncSessionLocal,
            redis_client=get_redis(),
            http_client=http,
            ml_client_id=settings.ml_client_id,
            ml_client_secret=settings.ml_client_secret,
            ml_initial_refresh_token=settings.ml_refresh_token,
        )
        await tokens.validate_on_startup()
        yield tokens


async def test_keep_fresh_restores_a_missing_cache(
    live_ml_tokens: MercadoLivreTokenService,
) -> None:
    redis = get_redis()
    await redis.delete(MercadoLivreTokenService.REDIS_KEY_ACCESS_TOKEN)

    await live_ml_tokens.keep_fresh()

    async with AsyncSessionLocal() as session:
        current = await MLTokenRepository(session).get_current_token()
    assert current is not None
    cached = await redis.get(MercadoLivreTokenService.REDIS_KEY_ACCESS_TOKEN)
    cached_str = cached if isinstance(cached, str) else cached.decode("utf-8")
    assert cached_str == current.access_token
    ttl = await redis.ttl(MercadoLivreTokenService.REDIS_KEY_ACCESS_TOKEN)
    assert 0 < ttl <= current.seconds_until_expiry()
