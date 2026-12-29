"""Manual sync trigger endpoints + sync_logs query."""

from __future__ import annotations

import math
from datetime import UTC, date, datetime, timedelta
from typing import Annotated, Any, Literal

import redis.asyncio as redis
import structlog
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Body,
    Depends,
    HTTPException,
    Query,
    Request,
    status,
)
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.api.dependencies import (
    db_session,
    get_queue_publisher,
    get_redis_client,
    get_sync_log_repository,
    get_tiny_client,
)
from tiny_mirror.api.schemas import (
    PaginationResponse,
    SyncLogListResponse,
    SyncLogResponse,
    SyncReconciliationResponse,
    SyncTriggerResponse,
)
from tiny_mirror.config import settings
from tiny_mirror.infrastructure.external.tiny_client import TinyAPIClient
from tiny_mirror.infrastructure.orm.models import SyncLogORM
from tiny_mirror.infrastructure.repositories.sync_log_repository import (
    SyncLogRepository,
)
from tiny_mirror.queue.publisher import QueuePublisher
from tiny_mirror.services.invoice_sync_service import InvoiceSyncService

router = APIRouter()
logger = structlog.get_logger(__name__)


# Dedup lock for manual sync triggers. SET NX EX returns True only if the
# key did not exist; subsequent calls within the TTL get a 409. The lock
# is intentionally never released — the TTL is the release.
_LOCK_KEY_PREFIX = "tiny-mirror:sync-lock:"


async def _acquire_sync_lock(redis_client: redis.Redis, sync_type: str) -> None:
    key = f"{_LOCK_KEY_PREFIX}{sync_type}"
    acquired = await redis_client.set(key, "1", nx=True, ex=settings.sync_trigger_lock_seconds)
    if not acquired:
        ttl = await redis_client.ttl(key)
        logger.info(
            "Manual sync trigger rejected: lock already held",
            sync_type=sync_type,
            ttl_seconds=ttl,
        )
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"A {sync_type} sync was triggered within the last "
                f"{settings.sync_trigger_lock_seconds}s; retry in ~{max(ttl, 1)}s."
            ),
        )


# ---------------------------------------------------------------------------
# Request bodies
# ---------------------------------------------------------------------------
class OrdersSyncRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lookback_hours: int | None = Field(default=None, ge=1, le=720)
    date_from: date | None = None
    date_to: date | None = None

    @model_validator(mode="after")
    def _validate_window(self) -> OrdersSyncRequest:
        if (self.date_from is None) != (self.date_to is None):
            raise ValueError("date_from and date_to must be supplied together")
        if (
            self.date_from is not None
            and self.date_to is not None
            and self.date_from > self.date_to
        ):
            raise ValueError("date_from must be <= date_to")
        if self.date_from is not None and self.lookback_hours is not None:
            raise ValueError("lookback_hours and date range are mutually exclusive")
        return self


# ---------------------------------------------------------------------------
# Trigger endpoints
# ---------------------------------------------------------------------------
@router.post(
    "/products",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=SyncTriggerResponse,
)
async def sync_products(
    sync_logs: SyncLogRepository = Depends(get_sync_log_repository),
    publisher: QueuePublisher = Depends(get_queue_publisher),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> SyncTriggerResponse:
    await _acquire_sync_lock(redis_client, "products")
    sync_log_id = await sync_logs.create_sync_log("products", metadata={"triggered_by": "manual"})
    await publisher.publish_sync_message(
        "products.full",
        {
            "triggered_by": "manual",
            "sync_log_id": sync_log_id,
            "published_at": datetime.now(UTC).isoformat(),
        },
    )
    return SyncTriggerResponse(message="Product sync triggered", sync_log_id=sync_log_id)


class OrdersReconcileRequest(BaseModel):
    """Body for ``POST /sync/orders/reconcile``.

    Defaults to a single-day reconciliation of yesterday — same as the
    daily cron — when no body is supplied.
    """

    model_config = ConfigDict(extra="forbid")

    date_from: date | None = None
    date_to: date | None = None

    @model_validator(mode="after")
    def _validate_window(self) -> OrdersReconcileRequest:
        if (self.date_from is None) != (self.date_to is None):
            raise ValueError("date_from and date_to must be supplied together")
        if (
            self.date_from is not None
            and self.date_to is not None
            and self.date_from > self.date_to
        ):
            raise ValueError("date_from must be <= date_to")
        return self


@router.post(
    "/orders/reconcile",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=SyncReconciliationResponse,
)
async def reconcile_orders(
    body: OrdersReconcileRequest = Body(default_factory=OrdersReconcileRequest),
    sync_logs: SyncLogRepository = Depends(get_sync_log_repository),
    publisher: QueuePublisher = Depends(get_queue_publisher),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> SyncReconciliationResponse:
    """Re-fetch every order whose ``dataAtualizacao`` falls within the
    given range and upsert them. One ``orders.full`` message per day so
    each day shows up as its own sync_log row. Default range covers
    yesterday only — same as the scheduled cron.
    """
    await _acquire_sync_lock(redis_client, "orders_reconciliation")

    today = datetime.now(UTC).date()
    if body.date_from is not None and body.date_to is not None:
        date_from = body.date_from
        date_to = body.date_to
    else:
        date_from = date_to = today - timedelta(days=1)

    sync_log_ids: list[int] = []
    cursor = date_from
    while cursor <= date_to:
        sync_log_id = await sync_logs.create_sync_log(
            "orders",
            metadata={
                "triggered_by": "manual",
                "mode": "reconcile",
                "target_date": cursor.isoformat(),
            },
        )
        await publisher.publish_sync_message(
            "orders.full",
            {
                "mode": "reconcile",
                "target_date": cursor.isoformat(),
                "sync_log_id": sync_log_id,
                "published_at": datetime.now(UTC).isoformat(),
            },
        )
        sync_log_ids.append(sync_log_id)
        cursor += timedelta(days=1)

    return SyncReconciliationResponse(
        message=f"Orders reconciliation triggered for {len(sync_log_ids)} day(s)",
        sync_log_ids=sync_log_ids,
        days_count=len(sync_log_ids),
        date_from=date_from,
        date_to=date_to,
    )


@router.post(
    "/orders",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=SyncTriggerResponse,
)
async def sync_orders(
    body: OrdersSyncRequest = Body(default_factory=OrdersSyncRequest),
    sync_logs: SyncLogRepository = Depends(get_sync_log_repository),
    publisher: QueuePublisher = Depends(get_queue_publisher),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> SyncTriggerResponse:
    await _acquire_sync_lock(redis_client, "orders")
    metadata: dict[str, Any] = {"triggered_by": "manual"}
    if body.date_from is not None and body.date_to is not None:
        metadata["date_from"] = body.date_from.isoformat()
        metadata["date_to"] = body.date_to.isoformat()
    elif body.lookback_hours is not None:
        metadata["lookback_hours"] = body.lookback_hours

    sync_log_id = await sync_logs.create_sync_log("orders", metadata=metadata)

    payload: dict[str, Any]
    if body.date_from is not None and body.date_to is not None:
        payload = {
            "is_historical": True,
            "date_from": body.date_from.isoformat(),
            "date_to": body.date_to.isoformat(),
            "sync_log_id": sync_log_id,
            "lookback_hours": None,
            "published_at": datetime.now(UTC).isoformat(),
        }
    else:
        payload = {
            "is_historical": False,
            "lookback_hours": body.lookback_hours or 2,
            "sync_log_id": sync_log_id,
            "date_from": None,
            "date_to": None,
            "published_at": datetime.now(UTC).isoformat(),
        }
    await publisher.publish_sync_message("orders.full", payload)

    return SyncTriggerResponse(message="Order sync triggered", sync_log_id=sync_log_id)


class StockHistorySyncRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lookback_days: int = Field(default=1, ge=1, le=30)


@router.post(
    "/stock_history",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=SyncTriggerResponse,
)
async def sync_stock_history(
    body: StockHistorySyncRequest = Body(default_factory=StockHistorySyncRequest),
    sync_logs: SyncLogRepository = Depends(get_sync_log_repository),
    publisher: QueuePublisher = Depends(get_queue_publisher),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> SyncTriggerResponse:
    await _acquire_sync_lock(redis_client, "stock_history")
    sync_log_id = await sync_logs.create_sync_log(
        "stock_history",
        metadata={"triggered_by": "manual", "lookback_days": body.lookback_days},
    )
    await publisher.publish_sync_message(
        "stock_history.full",
        {
            "sync_log_id": sync_log_id,
            "lookback_days": body.lookback_days,
            "published_at": datetime.now(UTC).isoformat(),
        },
    )
    return SyncTriggerResponse(
        message=f"Stock history sync triggered (lookback_days={body.lookback_days})",
        sync_log_id=sync_log_id,
    )


@router.post(
    "/purchase_orders",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=SyncTriggerResponse,
)
async def sync_purchase_orders(
    sync_logs: SyncLogRepository = Depends(get_sync_log_repository),
    publisher: QueuePublisher = Depends(get_queue_publisher),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> SyncTriggerResponse:
    await _acquire_sync_lock(redis_client, "purchase_orders")
    sync_log_id = await sync_logs.create_sync_log(
        "purchase_orders", metadata={"triggered_by": "manual"}
    )
    await publisher.publish_sync_message(
        "purchase_orders.full",
        {
            "sync_log_id": sync_log_id,
            "published_at": datetime.now(UTC).isoformat(),
        },
    )
    return SyncTriggerResponse(message="Purchase orders sync triggered", sync_log_id=sync_log_id)


@router.post(
    "/ml_listings",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=SyncTriggerResponse,
)
async def sync_ml_listings(
    sync_logs: SyncLogRepository = Depends(get_sync_log_repository),
    publisher: QueuePublisher = Depends(get_queue_publisher),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> SyncTriggerResponse:
    await _acquire_sync_lock(redis_client, "ml_listings")
    sync_log_id = await sync_logs.create_sync_log(
        "ml_listings", metadata={"triggered_by": "manual"}
    )
    await publisher.publish_sync_message(
        "ml_listings.full",
        {
            "sync_log_id": sync_log_id,
            "published_at": datetime.now(UTC).isoformat(),
        },
    )
    return SyncTriggerResponse(message="ML listings sync triggered", sync_log_id=sync_log_id)


class MlSalesSyncRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    days: int = Field(default=90, ge=1, le=365)


@router.post("/ml-sales", status_code=status.HTTP_202_ACCEPTED)
async def sync_ml_sales(
    request: Request,
    background: BackgroundTasks,
    body: MlSalesSyncRequest = Body(default_factory=MlSalesSyncRequest),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Backfill ``ml_sales_daily`` (qty + revenue por anúncio) da ML Orders API
    para os últimos ``days`` dias. Read-only quanto ao ML (só GET /orders/search),
    grava só no nosso espelho. Roda em background (o backfill de 90d é longo);
    re-executável.
    """
    await _acquire_sync_lock(redis_client, "ml_sales")
    ml_token_service = getattr(request.app.state, "ml_token_service", None)
    http_client = getattr(request.app.state, "http_client", None)
    if ml_token_service is None or http_client is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="ML credentials not configured",
        )

    from tiny_mirror.services.ml_sales_sync_service import MLSalesSyncService

    service = MLSalesSyncService(
        token_service=ml_token_service,
        http_client=http_client,
        ml_user_id=settings.ml_user_id,
    )
    background.add_task(service.backfill, days=body.days)
    logger.info("ML sales backfill triggered", days=body.days)
    return {"message": f"ML sales backfill triggered (days={body.days})", "days": body.days}


@router.post("/ml-orders", status_code=status.HTTP_202_ACCEPTED)
async def sync_ml_orders(
    request: Request,
    background: BackgroundTasks,
    body: MlSalesSyncRequest = Body(default_factory=MlSalesSyncRequest),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Backfill ``ml_orders`` / ``ml_order_items`` / ``ml_shipments`` from the
    ML Orders API for the last ``days`` days. Read-only on ML (GET only);
    writes only our mirror. Runs in background; re-runnable (upserts).
    """
    await _acquire_sync_lock(redis_client, "ml_orders")
    ml_token_service = getattr(request.app.state, "ml_token_service", None)
    http_client = getattr(request.app.state, "http_client", None)
    if ml_token_service is None or http_client is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="ML credentials not configured",
        )

    from tiny_mirror.services.ml_order_sync_service import MLOrderSyncService

    service = MLOrderSyncService(
        token_service=ml_token_service,
        http_client=http_client,
        ml_user_id=settings.ml_user_id,
    )
    background.add_task(service.sync, days=body.days)
    logger.info("ML orders backfill triggered", days=body.days)
    return {"message": f"ML orders backfill triggered (days={body.days})", "days": body.days}


@router.post("/ml-ads-costs", status_code=status.HTTP_202_ACCEPTED)
async def sync_ml_ads_costs(
    request: Request,
    background: BackgroundTasks,
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, str]:
    """Refresh ``ml_listing_ads_costs`` now. Read-only on ML. Runs in background."""
    await _acquire_sync_lock(redis_client, "ml_ads_costs")
    ads_service = getattr(request.app.state, "ml_ads_service", None)
    if ads_service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="ML credentials not configured",
        )

    from tiny_mirror.services.ads_cost_service import sync_ads_costs

    background.add_task(sync_ads_costs, ads_service)
    return {"message": "ML ads costs refresh triggered"}


class MlVisitsSyncRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    days: int = Field(default=150, ge=1, le=150)


@router.post("/ml-visits", status_code=status.HTTP_202_ACCEPTED)
async def sync_ml_visits(
    request: Request,
    background: BackgroundTasks,
    body: MlVisitsSyncRequest = Body(default_factory=MlVisitsSyncRequest),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Backfill ``ml_item_visits_daily`` for the last ``days`` days (ML allows at
    most 150). Read-only on ML; one GET per listing. Runs in background."""
    await _acquire_sync_lock(redis_client, "ml_visits")
    ml_token_service = getattr(request.app.state, "ml_token_service", None)
    http_client = getattr(request.app.state, "http_client", None)
    if ml_token_service is None or http_client is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="ML credentials not configured",
        )

    from tiny_mirror.services.ml_visits_sync_service import MLVisitsSyncService

    service = MLVisitsSyncService(token_service=ml_token_service, http_client=http_client)
    background.add_task(service.sync, days=body.days)
    logger.info("ML visits backfill triggered", days=body.days)
    return {"message": f"ML visits backfill triggered (days={body.days})", "days": body.days}


@router.post("/ml-account", status_code=status.HTTP_202_ACCEPTED)
async def sync_ml_account(
    request: Request,
    background: BackgroundTasks,
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Refresh the ML reputation snapshot and mirror new infractions (the first
    run loads the whole infraction history). Read-only on ML."""
    await _acquire_sync_lock(redis_client, "ml_account")
    ml_token_service = getattr(request.app.state, "ml_token_service", None)
    http_client = getattr(request.app.state, "http_client", None)
    if ml_token_service is None or http_client is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="ML credentials not configured",
        )

    from tiny_mirror.services.ml_account_health_service import MLAccountHealthService

    service = MLAccountHealthService(
        token_service=ml_token_service, http_client=http_client, ml_user_id=settings.ml_user_id
    )
    background.add_task(service.sync)
    logger.info("ML account health sync triggered")
    return {"message": "ML account health sync triggered"}


@router.post("/ml-item-health", status_code=status.HTTP_202_ACCEPTED)
async def sync_ml_item_health(
    request: Request,
    background: BackgroundTasks,
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Refresh ``ml_item_health`` (moderation/tags, quality, purchase experience)
    for every non-closed listing. Read-only on ML."""
    await _acquire_sync_lock(redis_client, "ml_item_health")
    ml_token_service = getattr(request.app.state, "ml_token_service", None)
    http_client = getattr(request.app.state, "http_client", None)
    if ml_token_service is None or http_client is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="ML credentials not configured",
        )

    from tiny_mirror.services.ml_item_health_service import MLItemHealthService

    service = MLItemHealthService(token_service=ml_token_service, http_client=http_client)
    background.add_task(service.sync)
    logger.info("ML item health sync triggered")
    return {"message": "ML item health sync triggered"}


@router.post("/ml-claims", status_code=status.HTTP_202_ACCEPTED)
async def sync_ml_claims(
    request: Request,
    background: BackgroundTasks,
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Mirror ML claims (reclamações/devoluções) with their reason; the first run
    loads the whole history. Read-only on ML."""
    await _acquire_sync_lock(redis_client, "ml_claims")
    ml_token_service = getattr(request.app.state, "ml_token_service", None)
    http_client = getattr(request.app.state, "http_client", None)
    if ml_token_service is None or http_client is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="ML credentials not configured",
        )

    from tiny_mirror.services.ml_claims_sync_service import MLClaimsSyncService

    service = MLClaimsSyncService(token_service=ml_token_service, http_client=http_client)
    background.add_task(service.sync)
    logger.info("ML claims sync triggered")
    return {"message": "ML claims sync triggered"}


class AmazonOrdersRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    days: int = Field(default=90, ge=1, le=730)


@router.post("/amazon-orders", status_code=status.HTTP_202_ACCEPTED)
async def sync_amazon_orders(
    request: Request,
    background: BackgroundTasks,
    body: AmazonOrdersRequest = Body(default_factory=AmazonOrdersRequest),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Backfill ``mp_orders`` (Amazon) for orders created in the last ``days``
    days. Read-only on Amazon; runs in background."""
    from tiny_mirror.scheduler.jobs import amazon_service

    service = amazon_service(getattr(request.app.state, "http_client", None))
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Amazon credentials not exported",
        )
    await _acquire_sync_lock(redis_client, "amazon_orders")
    background.add_task(service.sync_orders, created_days=body.days)
    logger.info("Amazon orders backfill triggered", days=body.days)
    return {"message": f"Amazon orders backfill triggered (days={body.days})", "days": body.days}


@router.post("/amazon-listings", status_code=status.HTTP_202_ACCEPTED)
async def sync_amazon_listings(
    request: Request,
    background: BackgroundTasks,
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Refresh ``mp_listings`` for Amazon (full pass). Read-only on Amazon."""
    from tiny_mirror.scheduler.jobs import amazon_service

    service = amazon_service(getattr(request.app.state, "http_client", None))
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Amazon credentials not exported",
        )
    await _acquire_sync_lock(redis_client, "amazon_listings")
    background.add_task(service.sync_listings)
    logger.info("Amazon listings sync triggered")
    return {"message": "Amazon listings sync triggered"}


@router.post("/shopee-orders", status_code=status.HTTP_202_ACCEPTED)
async def sync_shopee_orders(
    request: Request,
    background: BackgroundTasks,
    body: AmazonOrdersRequest = Body(default_factory=AmazonOrdersRequest),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Backfill ``mp_orders`` (Shopee) for orders created in the last ``days``
    days, in 15-day windows. Read-only on Shopee; runs in background."""
    from tiny_mirror.scheduler.jobs import shopee_service

    service = shopee_service(getattr(request.app.state, "http_client", None))
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Shopee credentials not exported",
        )
    await _acquire_sync_lock(redis_client, "shopee_orders")
    background.add_task(service.sync_orders, created_days=body.days)
    logger.info("Shopee orders backfill triggered", days=body.days)
    return {"message": f"Shopee orders backfill triggered (days={body.days})", "days": body.days}


@router.post("/shopee-listings", status_code=status.HTTP_202_ACCEPTED)
async def sync_shopee_listings(
    request: Request,
    background: BackgroundTasks,
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Refresh ``mp_listings`` for Shopee (full pass). Read-only on Shopee."""
    from tiny_mirror.scheduler.jobs import shopee_service

    service = shopee_service(getattr(request.app.state, "http_client", None))
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Shopee credentials not exported",
        )
    await _acquire_sync_lock(redis_client, "shopee_listings")
    background.add_task(service.sync_listings)
    logger.info("Shopee listings sync triggered")
    return {"message": "Shopee listings sync triggered"}


@router.post("/tiktok-orders", status_code=status.HTTP_202_ACCEPTED)
async def sync_tiktok_orders(
    request: Request,
    background: BackgroundTasks,
    body: AmazonOrdersRequest = Body(default_factory=AmazonOrdersRequest),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Backfill ``mp_orders`` (TikTok Shop) for orders created in the last
    ``days`` days. Read-only on TikTok; runs in background."""
    from tiny_mirror.scheduler.jobs import tiktok_service

    service = tiktok_service(getattr(request.app.state, "http_client", None))
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="TikTok credentials not exported",
        )
    await _acquire_sync_lock(redis_client, "tiktok_orders")
    background.add_task(service.sync_orders, created_days=body.days)
    logger.info("TikTok orders backfill triggered", days=body.days)
    return {"message": f"TikTok orders backfill triggered (days={body.days})", "days": body.days}


@router.post("/tiktok-listings", status_code=status.HTTP_202_ACCEPTED)
async def sync_tiktok_listings(
    request: Request,
    background: BackgroundTasks,
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Refresh ``mp_listings`` for TikTok Shop (full pass). Read-only on TikTok."""
    from tiny_mirror.scheduler.jobs import tiktok_service

    service = tiktok_service(getattr(request.app.state, "http_client", None))
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="TikTok credentials not exported",
        )
    await _acquire_sync_lock(redis_client, "tiktok_listings")
    background.add_task(service.sync_listings)
    logger.info("TikTok listings sync triggered")
    return {"message": "TikTok listings sync triggered"}


@router.post("/magalu-orders", status_code=status.HTTP_202_ACCEPTED)
async def sync_magalu_orders(
    request: Request,
    background: BackgroundTasks,
    body: AmazonOrdersRequest = Body(default_factory=AmazonOrdersRequest),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Backfill ``mp_orders`` (Magalu) for orders purchased in the last ``days``
    days, one day per window. Read-only on Magalu; runs in background."""
    from tiny_mirror.scheduler.jobs import magalu_service

    service = magalu_service(getattr(request.app.state, "http_client", None))
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Magalu credentials not exported",
        )
    await _acquire_sync_lock(redis_client, "magalu_orders")
    background.add_task(service.sync_orders, created_days=body.days)
    logger.info("Magalu orders backfill triggered", days=body.days)
    return {"message": f"Magalu orders backfill triggered (days={body.days})", "days": body.days}


@router.post("/magalu-listings", status_code=status.HTTP_202_ACCEPTED)
async def sync_magalu_listings(
    request: Request,
    background: BackgroundTasks,
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Refresh ``mp_listings`` for Magalu (full pass). Read-only on Magalu."""
    from tiny_mirror.scheduler.jobs import magalu_service

    service = magalu_service(getattr(request.app.state, "http_client", None))
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Magalu credentials not exported",
        )
    await _acquire_sync_lock(redis_client, "magalu_listings")
    background.add_task(service.sync_listings)
    logger.info("Magalu listings sync triggered")
    return {"message": "Magalu listings sync triggered"}


class InvoiceItemsBackfillRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    origin_type: str | None = Field(default="devolucao", max_length=20)
    date_from: date | None = None
    date_to: date | None = None
    limit: int | None = Field(default=None, ge=1, le=200_000)


@router.post("/invoice-items", status_code=status.HTTP_202_ACCEPTED)
async def backfill_invoice_items(
    background: BackgroundTasks,
    body: InvoiceItemsBackfillRequest = Body(default_factory=InvoiceItemsBackfillRequest),
    tiny_client: TinyAPIClient = Depends(get_tiny_client),
    publisher: QueuePublisher = Depends(get_queue_publisher),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    """Fetch the lines of mirrored NFs that have none (headers-only cold start
    of 2026-05-07). Defaults to return NFs (``origin_type=devolucao``); pass
    ``null`` for every type. Read-only on Tiny; runs in background, newest
    first, through the shared rate limiter."""
    await _acquire_sync_lock(redis_client, "invoice_items")
    service = InvoiceSyncService(tiny_client=tiny_client, queue_publisher=publisher)
    background.add_task(
        service.backfill_missing_items,
        origin_type=body.origin_type,
        date_from=body.date_from,
        date_to=body.date_to,
        limit=body.limit,
    )
    logger.info("Invoice items backfill triggered", **body.model_dump(mode="json"))
    return {"message": "Invoice items backfill triggered", **body.model_dump(mode="json")}


@router.post(
    "/stock",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=SyncTriggerResponse,
)
async def sync_stock(
    sync_logs: SyncLogRepository = Depends(get_sync_log_repository),
    publisher: QueuePublisher = Depends(get_queue_publisher),
    redis_client: redis.Redis = Depends(get_redis_client),
) -> SyncTriggerResponse:
    await _acquire_sync_lock(redis_client, "stock")
    sync_log_id = await sync_logs.create_sync_log("stock", metadata={"triggered_by": "manual"})
    await publisher.publish_sync_message(
        "stock.full",
        {
            "sync_log_id": sync_log_id,
            "published_at": datetime.now(UTC).isoformat(),
        },
    )
    return SyncTriggerResponse(message="Stock sync triggered", sync_log_id=sync_log_id)


# ---------------------------------------------------------------------------
# Query: GET /sync/logs
# ---------------------------------------------------------------------------
@router.get("/logs", response_model=SyncLogListResponse)
async def list_sync_logs(
    sync_type: Annotated[
        Literal["products", "orders", "stock", "sale_buckets", "token_rotation"] | None,
        Query(),
    ] = None,
    log_status: Annotated[
        Literal["running", "completed", "failed"] | None,
        Query(alias="status"),
    ] = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=100),
    session: AsyncSession = Depends(db_session),
) -> SyncLogListResponse:
    filters = []
    if sync_type is not None:
        filters.append(SyncLogORM.sync_type == sync_type)
    if log_status is not None:
        filters.append(SyncLogORM.status == log_status)

    base_query = select(SyncLogORM)
    for clause in filters:
        base_query = base_query.where(clause)

    list_query = (
        base_query.order_by(SyncLogORM.started_at.desc())
        .limit(page_size)
        .offset((page - 1) * page_size)
    )
    count_query = select(func.count(SyncLogORM.id))
    for clause in filters:
        count_query = count_query.where(clause)

    # See products.list_products: same session can't run queries concurrently.
    items_result = await session.execute(list_query)
    count_result = await session.execute(count_query)

    rows = items_result.scalars().all()
    total = int(count_result.scalar_one())
    total_pages = max(1, math.ceil(total / page_size)) if total > 0 else 0

    if total > 0 and page > total_pages:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Page out of range")

    items = [
        SyncLogResponse(
            id=int(row.id),
            sync_type=row.sync_type,
            status=row.status,
            started_at=row.started_at,
            completed_at=row.completed_at,
            items_processed=int(row.items_processed),
            items_failed=int(row.items_failed),
            error_message=row.error_message,
            metadata=row.sync_metadata,
        )
        for row in rows
    ]
    return SyncLogListResponse(
        items=items,
        pagination=PaginationResponse(
            page=page,
            page_size=page_size,
            total=total,
            total_pages=total_pages,
        ),
    )
