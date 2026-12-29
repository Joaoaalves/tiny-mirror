"""APScheduler jobs.

The jobs themselves never execute sync logic — they create a sync_log
row and publish a message on the corresponding queue. The actual work
runs on the consumers, so a slow job here cannot back-pressure the
scheduler.

Initial-sync logic lives next to the scheduler because it is part of
the same lifecycle: on the first boot against an empty database, we
fan out the historical 90-day catch-up the same way the cron jobs
would.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any

import structlog
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from tiny_mirror.config import settings
from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.infrastructure.repositories.invoice_repository import (
    PostgreSQLInvoiceRepository,
)
from tiny_mirror.infrastructure.repositories.product_repository import (
    PostgreSQLProductRepository,
)
from tiny_mirror.infrastructure.repositories.sync_log_repository import (
    SyncLogRepository,
)
from tiny_mirror.queue.publisher import QueuePublisher

if TYPE_CHECKING:
    from fastapi import FastAPI

    from tiny_mirror.infrastructure.external.mercadolivre_client import MercadoLivreAPIClient
    from tiny_mirror.services.token_service import TokenService


logger = structlog.get_logger(__name__)

# Defaults — overridable for tests.
TOKEN_ROTATION_MAX_RETRIES = 3
TOKEN_ROTATION_RETRY_DELAY_SECONDS = 300

JOB_DEFAULTS = {
    "coalesce": True,
    "max_instances": 1,
    "misfire_grace_time": 900,  # 15 min
}


# ---------------------------------------------------------------------------
# Scheduler lifecycle
# ---------------------------------------------------------------------------
def setup_scheduler(app: FastAPI) -> AsyncIOScheduler:
    """Create the scheduler, register the 5 cron jobs and start it.

    Cron expressions come from ``settings.*_cron`` — invalid expressions
    raise ``ValueError`` which we re-raise after a CRITICAL log so the
    service refuses to boot with broken schedules.
    """
    publisher: QueuePublisher = app.state.queue_publisher
    token_service: TokenService = app.state.token_service

    scheduler = AsyncIOScheduler(
        timezone="UTC",
        job_defaults=JOB_DEFAULTS,
    )

    try:
        triggers = {
            "token_rotation": CronTrigger.from_crontab(
                settings.token_rotation_cron, timezone="UTC"
            ),
            "products_sync": CronTrigger.from_crontab(settings.sync_products_cron, timezone="UTC"),
            "orders_sync": CronTrigger.from_crontab(settings.sync_orders_cron, timezone="UTC"),
            "orders_reconciliation": CronTrigger.from_crontab(
                settings.sync_orders_reconciliation_cron, timezone="UTC"
            ),
            "stock_full_sync": CronTrigger.from_crontab(settings.sync_stock_cron, timezone="UTC"),
            "sale_buckets_refresh": CronTrigger.from_crontab(
                settings.sync_buckets_cron, timezone="UTC"
            ),
            "invoices_sync": CronTrigger.from_crontab(settings.sync_invoices_cron, timezone="UTC"),
            "stock_history_sync": CronTrigger.from_crontab(
                settings.sync_stock_history_cron, timezone="UTC"
            ),
            "purchase_orders_sync": CronTrigger.from_crontab(
                settings.sync_purchase_orders_cron, timezone="UTC"
            ),
            "ml_listings_sync": CronTrigger.from_crontab(
                settings.sync_ml_listings_cron, timezone="UTC"
            ),
            "ml_fl_stock_sync": CronTrigger.from_crontab(
                settings.sync_ml_fl_stock_cron, timezone="UTC"
            ),
            "fl_stock_correction": CronTrigger.from_crontab(
                settings.sync_fl_correction_cron, timezone="UTC"
            ),
            "phantom_detection": CronTrigger.from_crontab(
                settings.sync_phantom_detection_cron, timezone="UTC"
            ),
            "sync_log_watchdog": CronTrigger.from_crontab(
                settings.sync_log_watchdog_cron, timezone="UTC"
            ),
            "fulfillment_reception_scan": CronTrigger.from_crontab(
                settings.sync_fulfillment_reception_cron, timezone="UTC"
            ),
            "manual_status_sync": CronTrigger.from_crontab(
                settings.sync_manual_status_cron, timezone="UTC"
            ),
            "ml_promo_recompute": CronTrigger.from_crontab(
                settings.sync_ml_promo_recompute_cron, timezone="UTC"
            ),
            "ml_promo_mirror_sweep": CronTrigger.from_crontab(
                settings.sync_ml_promo_mirror_cron, timezone="UTC"
            ),
            "ml_catalog_status_sync": CronTrigger.from_crontab(
                settings.sync_ml_catalog_status_cron, timezone="UTC"
            ),
            "ml_sales_sync": CronTrigger.from_crontab(settings.sync_ml_sales_cron, timezone="UTC"),
            "ml_sales_reconcile": CronTrigger.from_crontab(
                settings.sync_ml_sales_reconcile_cron, timezone="UTC"
            ),
            "flex_calibration": CronTrigger.from_crontab(
                settings.sync_flex_calibration_cron, timezone="UTC"
            ),
            "ml_orders_sync": CronTrigger.from_crontab(
                settings.sync_ml_orders_cron, timezone="UTC"
            ),
            "ml_orders_reconcile": CronTrigger.from_crontab(
                settings.sync_ml_orders_reconcile_cron, timezone="UTC"
            ),
            "ml_visits_sync": CronTrigger.from_crontab(
                settings.sync_ml_visits_cron, timezone="UTC"
            ),
            "ml_ads_costs": CronTrigger.from_crontab(
                settings.sync_ml_ads_costs_cron, timezone="UTC"
            ),
            "ml_account_health": CronTrigger.from_crontab(
                settings.sync_ml_account_health_cron, timezone="UTC"
            ),
            "ml_item_health": CronTrigger.from_crontab(
                settings.sync_ml_item_health_cron, timezone="UTC"
            ),
            "ml_claims": CronTrigger.from_crontab(settings.sync_ml_claims_cron, timezone="UTC"),
            "amazon_orders": CronTrigger.from_crontab(
                settings.sync_amazon_orders_cron, timezone="UTC"
            ),
            "amazon_listings": CronTrigger.from_crontab(
                settings.sync_amazon_listings_cron, timezone="UTC"
            ),
            "shopee_orders": CronTrigger.from_crontab(
                settings.sync_shopee_orders_cron, timezone="UTC"
            ),
            "shopee_listings": CronTrigger.from_crontab(
                settings.sync_shopee_listings_cron, timezone="UTC"
            ),
            "tiktok_orders": CronTrigger.from_crontab(
                settings.sync_tiktok_orders_cron, timezone="UTC"
            ),
            "tiktok_listings": CronTrigger.from_crontab(
                settings.sync_tiktok_listings_cron, timezone="UTC"
            ),
            "magalu_orders": CronTrigger.from_crontab(
                settings.sync_magalu_orders_cron, timezone="UTC"
            ),
            "magalu_listings": CronTrigger.from_crontab(
                settings.sync_magalu_listings_cron, timezone="UTC"
            ),
            "ml_panel_scrape": CronTrigger.from_crontab(
                settings.ml_panel_scrape_cron, timezone="UTC"
            ),
            "ml_promo_resubscribe": CronTrigger.from_crontab(
                settings.sync_ml_promo_resubscribe_cron, timezone="UTC"
            ),
            "ml_webhook_process": CronTrigger.from_crontab(
                settings.sync_ml_webhook_process_cron, timezone="UTC"
            ),
            "ml_token_keepalive": CronTrigger.from_crontab(
                settings.sync_ml_token_keepalive_cron, timezone="UTC"
            ),
        }
    except ValueError as exc:
        logger.critical(
            "Invalid cron expression in settings; service cannot start",
            error=str(exc),
        )
        raise

    async def _token_rotation() -> None:
        await token_rotation_job(token_service)

    async def _products_sync() -> None:
        await products_sync_job(publisher)

    async def _orders_sync() -> None:
        await orders_sync_job(publisher)

    async def _orders_reconciliation() -> None:
        await orders_reconciliation_job(publisher)

    async def _stock_full_sync() -> None:
        await stock_full_sync_job(publisher)

    async def _sale_buckets_refresh() -> None:
        await sale_buckets_refresh_job(publisher)

    async def _invoices_sync() -> None:
        await invoices_sync_job(publisher)

    async def _stock_history_sync() -> None:
        await stock_history_sync_job(publisher)

    async def _purchase_orders_sync() -> None:
        await purchase_orders_sync_job(publisher)

    async def _ml_listings_sync() -> None:
        await ml_listings_sync_job(publisher)

    async def _ml_fl_stock_sync() -> None:
        await ml_fl_stock_sync_job(publisher)

    async def _fl_stock_correction() -> None:
        await fl_stock_correction_job(publisher)

    async def _phantom_detection() -> None:
        await phantom_detection_job(publisher)

    async def _sync_log_watchdog() -> None:
        await sync_log_watchdog_job()

    ml_client: MercadoLivreAPIClient | None = getattr(app.state, "ml_client", None)

    async def _fulfillment_reception_scan() -> None:
        if ml_client is not None:
            await fulfillment_reception_scan_job(ml_client)
        else:
            logger.debug("Fulfillment reception scan skipped: ML client not configured")

    async def _manual_status_sync() -> None:
        await manual_status_sync_job()

    http_client = getattr(app.state, "http_client", None)

    async def _ml_promo_recompute() -> None:
        await ml_promo_recompute_job(http_client, app.state.ml_token_service)

    async def _ml_promo_mirror_sweep() -> None:
        await ml_promo_mirror_sweep_job(http_client, app.state.ml_token_service)

    async def _ml_catalog_status_sync() -> None:
        await ml_catalog_status_sync_job(http_client, app.state.ml_token_service)

    async def _ml_sales_sync() -> None:
        await ml_sales_sync_job(http_client, app.state.ml_token_service)

    async def _ml_sales_reconcile() -> None:
        await ml_sales_reconcile_job(http_client, app.state.ml_token_service)

    async def _flex_calibration() -> None:
        await flex_calibration_job(http_client, app.state.ml_token_service)

    async def _ml_orders_sync() -> None:
        await ml_orders_sync_job(
            http_client, app.state.ml_token_service, settings.sync_ml_orders_window_days
        )

    async def _ml_orders_reconcile() -> None:
        await ml_orders_sync_job(
            http_client, app.state.ml_token_service, settings.sync_ml_orders_reconcile_days
        )

    async def _ml_visits_sync() -> None:
        await ml_visits_sync_job(
            http_client, app.state.ml_token_service, settings.sync_ml_visits_window_days
        )

    async def _ml_ads_costs() -> None:
        await ml_ads_costs_job(app.state.ml_ads_service)

    async def _ml_account_health() -> None:
        await ml_account_health_job(http_client, app.state.ml_token_service)

    async def _ml_item_health() -> None:
        await ml_item_health_job(http_client, app.state.ml_token_service)

    async def _ml_claims() -> None:
        await ml_claims_sync_job(http_client, app.state.ml_token_service)

    async def _amazon_orders() -> None:
        await amazon_sync_job(http_client, "orders")

    async def _amazon_listings() -> None:
        await amazon_sync_job(http_client, "listings")

    async def _shopee_orders() -> None:
        await shopee_sync_job(http_client, "orders")

    async def _shopee_listings() -> None:
        await shopee_sync_job(http_client, "listings")

    async def _tiktok_orders() -> None:
        await tiktok_sync_job(http_client, "orders")

    async def _tiktok_listings() -> None:
        await tiktok_sync_job(http_client, "listings")

    async def _magalu_orders() -> None:
        await magalu_sync_job(http_client, "orders")

    async def _magalu_listings() -> None:
        await magalu_sync_job(http_client, "listings")

    async def _ml_panel_scrape() -> None:
        await ml_panel_scrape_job(http_client)

    async def _ml_promo_resubscribe() -> None:
        await ml_promo_resubscribe_job(http_client, app.state.ml_token_service)

    async def _ml_webhook_process() -> None:
        await ml_webhook_process_job(http_client, app.state.ml_token_service)

    async def _ml_token_keepalive() -> None:
        await ml_token_keepalive_job(getattr(app.state, "ml_token_service", None))

    scheduler.add_job(
        _token_rotation,
        trigger=triggers["token_rotation"],
        id="token_rotation",
        replace_existing=True,
    )
    scheduler.add_job(
        _products_sync,
        trigger=triggers["products_sync"],
        id="products_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _orders_sync,
        trigger=triggers["orders_sync"],
        id="orders_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _orders_reconciliation,
        trigger=triggers["orders_reconciliation"],
        id="orders_reconciliation",
        replace_existing=True,
    )
    scheduler.add_job(
        _stock_full_sync,
        trigger=triggers["stock_full_sync"],
        id="stock_full_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _sale_buckets_refresh,
        trigger=triggers["sale_buckets_refresh"],
        id="sale_buckets_refresh",
        replace_existing=True,
    )
    scheduler.add_job(
        _invoices_sync,
        trigger=triggers["invoices_sync"],
        id="invoices_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _stock_history_sync,
        trigger=triggers["stock_history_sync"],
        id="stock_history_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _purchase_orders_sync,
        trigger=triggers["purchase_orders_sync"],
        id="purchase_orders_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_listings_sync,
        trigger=triggers["ml_listings_sync"],
        id="ml_listings_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_fl_stock_sync,
        trigger=triggers["ml_fl_stock_sync"],
        id="ml_fl_stock_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _fl_stock_correction,
        trigger=triggers["fl_stock_correction"],
        id="fl_stock_correction",
        replace_existing=True,
    )
    scheduler.add_job(
        _phantom_detection,
        trigger=triggers["phantom_detection"],
        id="phantom_detection",
        replace_existing=True,
    )
    scheduler.add_job(
        _sync_log_watchdog,
        trigger=triggers["sync_log_watchdog"],
        id="sync_log_watchdog",
        replace_existing=True,
    )
    scheduler.add_job(
        _fulfillment_reception_scan,
        trigger=triggers["fulfillment_reception_scan"],
        id="fulfillment_reception_scan",
        replace_existing=True,
    )
    scheduler.add_job(
        _manual_status_sync,
        trigger=triggers["manual_status_sync"],
        id="manual_status_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_catalog_status_sync,
        trigger=triggers["ml_catalog_status_sync"],
        id="ml_catalog_status_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_promo_recompute,
        trigger=triggers["ml_promo_recompute"],
        id="ml_promo_recompute",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_promo_mirror_sweep,
        trigger=triggers["ml_promo_mirror_sweep"],
        id="ml_promo_mirror_sweep",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_sales_sync,
        trigger=triggers["ml_sales_sync"],
        id="ml_sales_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_sales_reconcile,
        trigger=triggers["ml_sales_reconcile"],
        id="ml_sales_reconcile",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_orders_sync,
        trigger=triggers["ml_orders_sync"],
        id="ml_orders_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_orders_reconcile,
        trigger=triggers["ml_orders_reconcile"],
        id="ml_orders_reconcile",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_visits_sync,
        trigger=triggers["ml_visits_sync"],
        id="ml_visits_sync",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_ads_costs,
        trigger=triggers["ml_ads_costs"],
        id="ml_ads_costs",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_account_health,
        trigger=triggers["ml_account_health"],
        id="ml_account_health",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_item_health,
        trigger=triggers["ml_item_health"],
        id="ml_item_health",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_claims,
        trigger=triggers["ml_claims"],
        id="ml_claims",
        replace_existing=True,
    )
    scheduler.add_job(
        _amazon_orders,
        trigger=triggers["amazon_orders"],
        id="amazon_orders",
        replace_existing=True,
    )
    scheduler.add_job(
        _amazon_listings,
        trigger=triggers["amazon_listings"],
        id="amazon_listings",
        replace_existing=True,
    )
    scheduler.add_job(
        _shopee_orders,
        trigger=triggers["shopee_orders"],
        id="shopee_orders",
        replace_existing=True,
    )
    scheduler.add_job(
        _shopee_listings,
        trigger=triggers["shopee_listings"],
        id="shopee_listings",
        replace_existing=True,
    )
    scheduler.add_job(
        _tiktok_orders,
        trigger=triggers["tiktok_orders"],
        id="tiktok_orders",
        replace_existing=True,
    )
    scheduler.add_job(
        _tiktok_listings,
        trigger=triggers["tiktok_listings"],
        id="tiktok_listings",
        replace_existing=True,
    )
    scheduler.add_job(
        _magalu_orders,
        trigger=triggers["magalu_orders"],
        id="magalu_orders",
        replace_existing=True,
    )
    scheduler.add_job(
        _magalu_listings,
        trigger=triggers["magalu_listings"],
        id="magalu_listings",
        replace_existing=True,
    )
    scheduler.add_job(
        _flex_calibration,
        trigger=triggers["flex_calibration"],
        id="flex_calibration",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_panel_scrape,
        trigger=triggers["ml_panel_scrape"],
        id="ml_panel_scrape",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_promo_resubscribe,
        trigger=triggers["ml_promo_resubscribe"],
        id="ml_promo_resubscribe",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_webhook_process,
        trigger=triggers["ml_webhook_process"],
        id="ml_webhook_process",
        replace_existing=True,
    )
    scheduler.add_job(
        _ml_token_keepalive,
        trigger=triggers["ml_token_keepalive"],
        id="ml_token_keepalive",
        replace_existing=True,
    )

    scheduler.start()
    logger.info("Scheduler started", jobs_count=len(scheduler.get_jobs()))
    return scheduler


def shutdown_scheduler(scheduler: AsyncIOScheduler | None) -> None:
    if scheduler is None:
        return
    scheduler.shutdown(wait=False)
    logger.info("Scheduler stopped")


# ---------------------------------------------------------------------------
# Initial sync trigger (called from lifespan after setup_scheduler)
# ---------------------------------------------------------------------------
async def _mark_sync_log_failed(sync_log_id: int, error_message: str) -> None:
    try:
        async with AsyncSessionLocal() as session:
            await SyncLogRepository(session).update_sync_log_failed(
                sync_log_id,
                error_message=error_message,
                items_processed=0,
                items_failed=0,
            )
    except Exception:  # pragma: no cover — secondary failure logged
        logger.exception("Failed to mark sync_log as failed", sync_log_id=sync_log_id)


async def check_and_trigger_initial_sync(app: FastAPI) -> None:
    publisher: QueuePublisher = app.state.queue_publisher

    async with AsyncSessionLocal() as session:
        product_count = await PostgreSQLProductRepository(session).count()
        invoice_count = await PostgreSQLInvoiceRepository(session).count()

    if product_count > 0:
        logger.info(
            "Database has existing data, skipping orders/products/stock initial sync",
            product_count=product_count,
        )
    else:
        logger.info(
            "Empty database detected, triggering initial historical sync. This may take a while."
        )

        today = datetime.now(UTC).date()
        history_start = today - timedelta(days=90)

        async with AsyncSessionLocal() as session:
            sync_logs = SyncLogRepository(session)
            products_log = await sync_logs.create_sync_log(
                "products", metadata={"triggered_by": "initial_sync"}
            )
            orders_log = await sync_logs.create_sync_log(
                "orders",
                metadata={
                    "triggered_by": "initial_sync",
                    "days": 90,
                    "date_from": history_start.isoformat(),
                    "date_to": today.isoformat(),
                },
            )
            stock_log = await sync_logs.create_sync_log(
                "stock", metadata={"triggered_by": "initial_sync"}
            )

        initial_messages: list[tuple[str, dict[str, Any], int]] = [
            (
                "products.full",
                {
                    "triggered_by": "initial_sync",
                    "sync_log_id": products_log,
                    "published_at": datetime.now(UTC).isoformat(),
                },
                products_log,
            ),
            (
                "orders.full",
                {
                    "is_historical": True,
                    "date_from": history_start.isoformat(),
                    "date_to": today.isoformat(),
                    "lookback_hours": None,
                    "sync_log_id": orders_log,
                    "published_at": datetime.now(UTC).isoformat(),
                },
                orders_log,
            ),
            (
                "stock.full",
                {
                    "sync_log_id": stock_log,
                    "published_at": datetime.now(UTC).isoformat(),
                },
                stock_log,
            ),
        ]
        for queue_type, message, log_id in initial_messages:
            # A publish failure (e.g. RabbitMQ briefly down) must not crash
            # startup nor strand the sync_log in 'running' forever.
            try:
                await publisher.publish_sync_message(queue_type, message)
            except Exception as exc:
                logger.error(
                    "Initial sync publish failed; sync will retry on next startup",
                    queue_type=queue_type,
                    sync_log_id=log_id,
                    error=str(exc),
                )
                await _mark_sync_log_failed(log_id, f"Initial sync publish failed: {exc}")

        logger.info(
            "Initial sync triggered. Products, orders (90 days) and stock are "
            "being synchronized in the background.",
            products_sync_log_id=products_log,
            orders_sync_log_id=orders_log,
            stock_sync_log_id=stock_log,
        )

    # Invoice cold start is independent of the orders/products check — it runs
    # whenever the invoices table is empty, even on a redeploy against an
    # existing DB that already has orders but was updated to add invoice sync.
    if invoice_count == 0:
        logger.info(
            "Invoices table empty, triggering cold start. "
            "This will sync all historical NFs and may take several minutes."
        )
        async with AsyncSessionLocal() as session:
            invoices_log = await SyncLogRepository(session).create_sync_log(
                "invoices",
                metadata={"triggered_by": "cold_start"},
            )
        try:
            await publisher.publish_sync_message(
                "invoices.full",
                {
                    "is_cold_start": True,
                    "sync_log_id": invoices_log,
                    "published_at": datetime.now(UTC).isoformat(),
                },
            )
        except Exception as exc:
            logger.error(
                "Invoice cold start publish failed; will retry on next startup",
                sync_log_id=invoices_log,
                error=str(exc),
            )
            await _mark_sync_log_failed(invoices_log, f"Cold start publish failed: {exc}")
        else:
            logger.info("Invoice cold start triggered", invoices_sync_log_id=invoices_log)
    else:
        logger.info(
            "Invoices table has existing data, skipping cold start",
            invoice_count=invoice_count,
        )


# ---------------------------------------------------------------------------
# Individual jobs
# ---------------------------------------------------------------------------
async def token_rotation_job(
    token_service: TokenService,
    *,
    max_retries: int = TOKEN_ROTATION_MAX_RETRIES,
    retry_delay_seconds: int = TOKEN_ROTATION_RETRY_DELAY_SECONDS,
) -> None:
    """Rotate the OAuth token proactively, retrying internally on failure.

    APScheduler swallows job exceptions and continues scheduling, so the
    job logs CRITICAL on exhausted retries instead of raising — the
    operator must see the alert in the structured log stream.
    """
    logger.info("Token rotation job started")

    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            new_token = await token_service.refresh_tokens()
            logger.info(
                "Token rotation completed successfully",
                attempt=attempt,
                new_expires_at=new_token.expires_at.isoformat(),
            )
            return
        except Exception as exc:
            last_error = exc
            if attempt < max_retries:
                logger.warning(
                    "Token rotation retry scheduled",
                    attempt=attempt,
                    error=str(exc),
                )
                await asyncio.sleep(retry_delay_seconds)
            else:
                logger.critical(
                    "Token rotation failed after all retries. " "Manual intervention required.",
                    total_attempts=attempt,
                    error=str(exc),
                )

    # Defensive: only reachable if max_retries == 0.
    if last_error is not None and max_retries == 0:
        logger.critical(
            "Token rotation skipped: max_retries=0",
            error=str(last_error),
        )


async def products_sync_job(publisher: QueuePublisher) -> None:
    logger.info("Products sync job started")
    await _trigger_sync(
        publisher,
        sync_type="products",
        queue_type="products.full",
        message_extra={"triggered_by": "scheduler"},
        log_metadata={"triggered_by": "scheduler"},
    )


async def orders_sync_job(publisher: QueuePublisher) -> None:
    logger.info("Orders sync job started")
    await _trigger_sync(
        publisher,
        sync_type="orders",
        queue_type="orders.full",
        message_extra={
            "is_historical": False,
            "lookback_hours": 2,
            "date_from": None,
            "date_to": None,
        },
        log_metadata={"triggered_by": "scheduler", "lookback_hours": 2},
    )


async def orders_reconciliation_job(publisher: QueuePublisher) -> None:
    """Daily safety net: re-fetch every order updated yesterday and upsert
    them, so cancellations and other status drift the incremental cron
    cannot see still land in the mirror within ~24h.
    """
    yesterday = (datetime.now(UTC) - timedelta(days=1)).date()
    logger.info("Orders reconciliation job started", target_date=yesterday.isoformat())
    await _trigger_sync(
        publisher,
        sync_type="orders",
        queue_type="orders.full",
        message_extra={
            "mode": "reconcile",
            "target_date": yesterday.isoformat(),
        },
        log_metadata={
            "triggered_by": "scheduler",
            "mode": "reconcile",
            "target_date": yesterday.isoformat(),
        },
    )


async def stock_full_sync_job(publisher: QueuePublisher) -> None:
    logger.info("Stock full sync job started")
    await _trigger_sync(
        publisher,
        sync_type="stock",
        queue_type="stock.full",
        message_extra={},
        log_metadata={"triggered_by": "scheduler"},
    )


async def sync_log_watchdog_job() -> None:
    """Force-close sync_logs that overstay the running window.

    A row may stay in ``running`` indefinitely when items escape into a
    DLQ (no counter update) or when the consumer crashed mid-run. Tiny's
    60 req/min rate limit makes legitimate runs slow, so the threshold
    is intentionally generous (``settings.sync_log_running_max_minutes``,
    default 90). The dashboard then reflects reality without killing
    healthy long-running passes.
    """
    async with AsyncSessionLocal() as session:
        closed = await SyncLogRepository(session).mark_stalled_as_failed(
            max_minutes=settings.sync_log_running_max_minutes
        )
    if closed:
        logger.warning(
            "Watchdog auto-closed stalled sync_logs",
            count=closed,
            max_minutes=settings.sync_log_running_max_minutes,
        )


async def invoices_sync_job(publisher: QueuePublisher) -> None:
    logger.info("Invoices sync job started")
    await _trigger_sync(
        publisher,
        sync_type="invoices",
        queue_type="invoices.full",
        message_extra={},
        log_metadata={"triggered_by": "scheduler"},
    )


async def stock_history_sync_job(publisher: QueuePublisher) -> None:
    logger.info("Stock history sync job started")
    await _trigger_sync(
        publisher,
        sync_type="stock_history",
        queue_type="stock_history.full",
        message_extra={"triggered_by": "scheduler"},
        log_metadata={"triggered_by": "scheduler"},
    )


async def purchase_orders_sync_job(publisher: QueuePublisher) -> None:
    logger.info("Purchase orders sync job started")
    await _trigger_sync(
        publisher,
        sync_type="purchase_orders",
        queue_type="purchase_orders.full",
        message_extra={"triggered_by": "scheduler"},
        log_metadata={"triggered_by": "scheduler"},
    )


async def ml_listings_sync_job(publisher: QueuePublisher) -> None:
    logger.info("ML listings sync job started")
    await _trigger_sync(
        publisher,
        sync_type="ml_listings",
        queue_type="ml_listings.full",
        message_extra={"triggered_by": "scheduler"},
        log_metadata={"triggered_by": "scheduler"},
    )


async def ml_fl_stock_sync_job(publisher: QueuePublisher) -> None:
    """Every 15 min: refresh the Full Mercado Livre stock_deposits row
    for every FL-exposed product, sourcing the truth from ML's Inventory
    API (no Tiny round-trip).
    """
    logger.info("ML FL stock sync job started")
    await _trigger_sync(
        publisher,
        sync_type="ml_fl_stock",
        queue_type="ml_fl_stock.full",
        message_extra={"triggered_by": "scheduler"},
        log_metadata={"triggered_by": "scheduler"},
    )


async def fl_stock_correction_job(publisher: QueuePublisher) -> None:
    """Hourly: detects FL deposit mismatch in Tiny (vs our ML-truth DB)
    and applies tipo=B balance for base SKUs, capturing forensic context
    in fl_stock_corrections_log.
    """
    logger.info("FL stock correction job started")
    await _trigger_sync(
        publisher,
        sync_type="fl_stock_correction",
        queue_type="fl_stock_correction.full",
        message_extra={"triggered_by": "scheduler"},
        log_metadata={"triggered_by": "scheduler"},
    )


async def phantom_detection_job(publisher: QueuePublisher) -> None:
    """Daily: identifies phantom products (SKUs with excluded duplicates
    absorbing ML orders) and logs them in phantom_products_log for
    operator review."""
    logger.info("Phantom detection job started")
    await _trigger_sync(
        publisher,
        sync_type="phantom_detection",
        queue_type="phantom_detection.full",
        message_extra={"triggered_by": "scheduler"},
        log_metadata={"triggered_by": "scheduler"},
    )


async def sale_buckets_refresh_job(publisher: QueuePublisher) -> None:
    logger.info("Sale buckets refresh job started")
    today: date = datetime.now(UTC).date()
    history_start = today - timedelta(days=90)
    try:
        await publisher.publish_sync_message(
            "buckets.refresh",
            {
                "date_from": history_start.isoformat(),
                "date_to": today.isoformat(),
                "triggered_by": "scheduler",
                "published_at": datetime.now(UTC).isoformat(),
            },
        )
        logger.info(
            "Sale buckets refresh job triggered",
            date_from=history_start.isoformat(),
            date_to=today.isoformat(),
        )
    except Exception as exc:
        logger.error(
            "Sale buckets refresh job failed to trigger",
            error=str(exc),
        )


# ---------------------------------------------------------------------------
async def _trigger_sync(
    publisher: QueuePublisher,
    *,
    sync_type: str,
    queue_type: str,
    message_extra: dict[str, Any],
    log_metadata: dict[str, Any],
) -> None:
    sync_log_id: int | None = None
    try:
        async with AsyncSessionLocal() as session:
            sync_log_id = await SyncLogRepository(session).create_sync_log(
                sync_type, metadata=log_metadata
            )
        message = {
            "sync_log_id": sync_log_id,
            "published_at": datetime.now(UTC).isoformat(),
            **message_extra,
        }
        await publisher.publish_sync_message(queue_type, message)
        logger.info(
            f"{sync_type.capitalize()} sync job triggered",
            sync_log_id=sync_log_id,
        )
    except Exception as exc:
        logger.error(
            f"{sync_type.capitalize()} sync job failed to trigger",
            error=str(exc),
            sync_log_id=sync_log_id,
        )
        if sync_log_id is not None:
            try:
                async with AsyncSessionLocal() as session:
                    await SyncLogRepository(session).update_sync_log_failed(
                        sync_log_id,
                        error_message=f"Job trigger failed: {exc}",
                        items_processed=0,
                        items_failed=0,
                    )
            except Exception:  # pragma: no cover — secondary failure logged
                logger.exception("Failed to mark sync_log as failed", sync_log_id=sync_log_id)


async def manual_status_sync_job() -> None:
    """Pull operator's manual SKU classification from the GAS Web App and
    upsert into ``products.manual_status``. No-ops if not configured.
    """
    if not settings.sheets_sa_key_path or not settings.sheets_spreadsheet_id:
        logger.debug("Manual status sync skipped: Sheets SA key / spreadsheet not configured")
        return
    import httpx

    from tiny_mirror.services.manual_status_sync_service import (
        ManualStatusSyncError,
        ManualStatusSyncService,
    )
    from tiny_mirror.services.sheets_manual_status import SheetsManualStatusFetcher

    logger.info("Manual status sync job started")
    async with httpx.AsyncClient() as http:
        fetcher = SheetsManualStatusFetcher(
            http,
            key_path=settings.sheets_sa_key_path,
            spreadsheet_id=settings.sheets_spreadsheet_id,
            range_a1=settings.sheets_manual_status_range,
        )
        service = ManualStatusSyncService(source=fetcher)
        try:
            async with AsyncSessionLocal() as session:
                stats = await service.run(session)
            logger.info("Manual status sync job completed", **stats)
        except ManualStatusSyncError as exc:
            logger.error("Manual status sync job failed", error=str(exc))


async def ml_promo_mirror_sweep_job(http_client: Any, ml_token_service: Any = None) -> None:
    """Sweep FREQUENTE do espelho AS-IS (a cada poucas horas): re-sincroniza
    ml_promotions de TODOS os anúncios (sync_all = upsert do que o ML retorna +
    DELETE do que sumiu). Tira da tela as promoções que o ML retirou durante o dia
    (campanha encerrada) ANTES do recompute diário — é o que evita "promoção que
    não existe". Leve de propósito: NÃO recalcula caps nem decisões, só o espelho.
    """
    if http_client is None or ml_token_service is None:
        logger.debug("ML promo mirror sweep skipped: no http/token")
        return
    from tiny_mirror.services.ml_promotion_service import MLPromotionService
    from tiny_mirror.services.promotion_mirror_service import PromotionMirrorService

    svc = MLPromotionService(token_service=ml_token_service, http_client=http_client)
    async with AsyncSessionLocal() as session:
        stats = await PromotionMirrorService(svc).sync_all(session)
    logger.info("ML promo mirror sweep done", **stats)


async def ml_promo_recompute_job(http_client: Any, ml_token_service: Any = None) -> None:
    """Daily: pull the full ml_costs_snapshot from the GAS bulk endpoint
    (one HTTP call instead of N), then recompute ml_promo_caps targeting
    10% margin / 30% absolute cap.

    No-ops when the GAS endpoint is not configured.
    """
    if not settings.gas_base_url or not settings.gas_token or http_client is None:
        logger.debug("ML promo recompute skipped: GAS or http client not configured")
        return

    from tiny_mirror.services.cap_recompute_service import recompute_all_caps
    from tiny_mirror.services.cost_refresh_service import (
        CostRefreshError,
        refresh_all_from_bulk,
    )
    from tiny_mirror.services.gas_client import GASClient
    from tiny_mirror.services.ml_promotion_service import MLPromotionService

    logger.info("ML promo recompute job started")
    gas = GASClient(
        http=http_client,
        base_url=settings.gas_base_url,
        token=settings.gas_token,
        timeout_seconds=settings.gas_http_timeout_seconds,
    )
    promo_service = (
        MLPromotionService(token_service=ml_token_service, http_client=http_client)
        if ml_token_service is not None
        else None
    )
    async with AsyncSessionLocal() as session:
        try:
            refresh_stats = await refresh_all_from_bulk(session, gas)
        except CostRefreshError as exc:
            logger.error("ML promo recompute aborted: cost refresh failed", error=str(exc))
            return
        cap_stats = await recompute_all_caps(
            session, service=promo_service, actor="scheduler-daily"
        )
        # Sweep stale pending decisions immediately after caps refresh
        # so the rows we just regenerated thresholds for get checked
        # against the new values in the same transaction window.
        expire_stats: dict[str, Any] = {}
        reconcile_stats: dict[str, Any] = {}
        mirror_stats: dict[str, int] = {}
        if promo_service is not None:
            expire_stats = await promo_service.expire_stale_decisions(session)
            # Reconcilia as STARTED de TODOS os anúncios ativos (com ou sem cap):
            # fecha o ponto cego do generate, que só varre SKUs com cap. Sem isto,
            # anúncios sem cap com promoção ativa (ex.: SELLER_CAMPAIGN) somem das
            # Inscritas e aparecem errados como "sem promoção".
            reconcile_stats = await promo_service.reconcile_started_promos(session)
            # Espelho AS-IS das promoções (FATO) — reconcile diário de segurança.
            from tiny_mirror.services.promotion_mirror_service import PromotionMirrorService

            mirror_stats = await PromotionMirrorService(promo_service).sync_all(session)
        logger.info(
            "ML promo recompute job completed",
            **refresh_stats,
            **{k: v for k, v in cap_stats.items() if k != "examples"},
            **{f"expire_{k}": v for k, v in expire_stats.items() if k != "by_reason"},
            **{f"reconcile_{k}": v for k, v in reconcile_stats.items()},
            **{f"mirror_{k}": v for k, v in mirror_stats.items()},
        )


async def ml_catalog_status_sync_job(http_client: Any, ml_token_service: Any) -> None:
    """Daily: refresh ``ml_catalog_status`` by calling
    /items/{MLB}/price_to_win for every active MLB.

    No-ops when ML credentials are not configured. Each per-MLB HTTP
    failure is logged but does not abort the run (existing row is kept).
    """
    if ml_token_service is None or http_client is None:
        logger.debug("ML catalog status sync skipped: ML token / http not configured")
        return

    from tiny_mirror.services.catalog_status_sync_service import CatalogStatusSyncService

    logger.info("ML catalog status sync job started")
    service = CatalogStatusSyncService(token_service=ml_token_service, http_client=http_client)
    async with AsyncSessionLocal() as session:
        stats = await service.refresh_all(session)
    logger.info("ML catalog status sync job completed", **stats)


async def ml_sales_sync_job(http_client: Any, ml_token_service: Any) -> None:
    """Daily: refresh ``ml_sales_daily`` (vendas por anúncio, só ML) da ML
    Orders API. Janela curta (settings.sync_ml_sales_window_days) pra pegar
    pedidos novos e confirmações tardias. No-op sem credenciais ML."""
    if ml_token_service is None or http_client is None:
        logger.debug("ML sales sync skipped: ML token / http not configured")
        return

    from tiny_mirror.config import settings
    from tiny_mirror.services.ml_sales_sync_service import MLSalesSyncService

    logger.info("ML sales sync job started")
    service = MLSalesSyncService(
        token_service=ml_token_service,
        http_client=http_client,
        ml_user_id=settings.ml_user_id,
    )
    stats = await service.backfill(days=settings.sync_ml_sales_window_days)
    logger.info("ML sales sync job completed", **stats)


async def ml_sales_reconcile_job(http_client: Any, ml_token_service: Any) -> None:
    """Weekly: re-backfill a WIDER window of ``ml_sales_daily`` so old-order
    status changes (cancellations/returns) that fall outside the daily 7-day
    window still get corrected. The daily cron only re-fetches recent days, so
    without this, a sale cancelled weeks later stays counted forever."""
    if ml_token_service is None or http_client is None:
        logger.debug("ML sales reconcile skipped: ML token / http not configured")
        return

    from tiny_mirror.config import settings
    from tiny_mirror.services.ml_sales_sync_service import MLSalesSyncService

    logger.info("ML sales reconcile job started")
    service = MLSalesSyncService(
        token_service=ml_token_service,
        http_client=http_client,
        ml_user_id=settings.ml_user_id,
    )
    stats = await service.backfill(days=settings.sync_ml_sales_reconcile_days)
    logger.info("ML sales reconcile job completed", **stats)


async def ml_orders_sync_job(http_client: Any, ml_token_service: Any, days: int) -> None:
    """Refresh ``ml_orders`` / ``ml_order_items`` / ``ml_shipments`` for orders
    created in the last ``days`` days (hourly short window + weekly wide pass).
    Read-only on ML. No-op without ML credentials."""
    if ml_token_service is None or http_client is None:
        logger.debug("ML orders sync skipped: ML token / http not configured")
        return

    from tiny_mirror.config import settings
    from tiny_mirror.services.ml_order_sync_service import MLOrderSyncService

    service = MLOrderSyncService(
        token_service=ml_token_service,
        http_client=http_client,
        ml_user_id=settings.ml_user_id,
    )
    await service.sync(days=days)


async def ml_visits_sync_job(http_client: Any, ml_token_service: Any, days: int) -> None:
    """Refresh ``ml_item_visits_daily`` for the last ``days`` days. Read-only
    on ML. No-op without ML credentials."""
    if ml_token_service is None or http_client is None:
        logger.debug("ML visits sync skipped: ML token / http not configured")
        return

    from tiny_mirror.services.ml_visits_sync_service import MLVisitsSyncService

    await MLVisitsSyncService(token_service=ml_token_service, http_client=http_client).sync(
        days=days
    )


async def ml_ads_costs_job(ml_ads_service: Any) -> None:
    """Refresh what each listing spent on ads. Read-only on ML."""
    if ml_ads_service is None:
        logger.debug("ML ads costs skipped: ML credentials not configured")
        return

    from tiny_mirror.services.ads_cost_service import sync_ads_costs

    await sync_ads_costs(ml_ads_service)


async def ml_account_health_job(http_client: Any, ml_token_service: Any) -> None:
    """Daily ML reputation snapshot + new infractions. Read-only on ML."""
    if ml_token_service is None or http_client is None:
        logger.debug("ML account health skipped: ML token / http not configured")
        return

    from tiny_mirror.services.ml_account_health_service import MLAccountHealthService

    await MLAccountHealthService(
        token_service=ml_token_service, http_client=http_client, ml_user_id=settings.ml_user_id
    ).sync()


async def ml_item_health_job(http_client: Any, ml_token_service: Any) -> None:
    """Daily listing health: moderation/tags, quality, purchase experience.
    Read-only on ML."""
    if ml_token_service is None or http_client is None:
        logger.debug("ML item health skipped: ML token / http not configured")
        return

    from tiny_mirror.services.ml_item_health_service import MLItemHealthService

    await MLItemHealthService(token_service=ml_token_service, http_client=http_client).sync()


async def ml_claims_sync_job(http_client: Any, ml_token_service: Any) -> None:
    """ML claims (reclamações/devoluções) with reason, incremental. Read-only on ML."""
    if ml_token_service is None or http_client is None:
        logger.debug("ML claims sync skipped: ML token / http not configured")
        return

    from tiny_mirror.services.ml_claims_sync_service import MLClaimsSyncService

    await MLClaimsSyncService(token_service=ml_token_service, http_client=http_client).sync()


def amazon_service(http_client: Any) -> Any:
    """AmazonSyncService over the exported credentials, or None if not exported."""
    from tiny_mirror.infrastructure.external.amazon_spapi_client import AmazonSPAPIClient
    from tiny_mirror.infrastructure.external.marketplace_credentials import (
        MarketplaceCredentials,
    )
    from tiny_mirror.services.amazon_sync_service import AmazonSyncService

    creds = MarketplaceCredentials(settings.marketplace_credentials_file)
    if http_client is None or creds.section("amazon_spapi") is None:
        return None
    return AmazonSyncService(AmazonSPAPIClient(http_client, creds))


async def amazon_sync_job(http_client: Any, what: str) -> None:
    """Amazon orders (hourly, by last update) or listings (daily). Read-only."""
    service = amazon_service(http_client)
    if service is None:
        logger.debug("Amazon sync skipped: credentials not exported")
        return
    if what == "orders":
        await service.sync_orders(updated_hours=settings.sync_amazon_orders_updated_hours)
    else:
        await service.sync_listings()


def shopee_service(http_client: Any) -> Any:
    """ShopeeSyncService over the exported credentials, or None if not exported."""
    from tiny_mirror.infrastructure.external.marketplace_credentials import (
        MarketplaceCredentials,
    )
    from tiny_mirror.infrastructure.external.shopee_client import ShopeeClient
    from tiny_mirror.services.shopee_sync_service import ShopeeSyncService

    creds = MarketplaceCredentials(settings.marketplace_credentials_file)
    if http_client is None or creds.section("shopee_seller") is None:
        return None
    return ShopeeSyncService(ShopeeClient(http_client, creds))


async def shopee_sync_job(http_client: Any, what: str) -> None:
    """Shopee orders (hourly, by update time) or listings (daily). Read-only.
    An expired exported token skips the run: OpenClaw refreshes it, never us."""
    from tiny_mirror.infrastructure.external.shopee_client import ShopeeTokenExpired

    service = shopee_service(http_client)
    if service is None:
        logger.debug("Shopee sync skipped: credentials not exported")
        return
    try:
        if what == "orders":
            await service.sync_orders(updated_hours=settings.sync_shopee_orders_updated_hours)
        else:
            await service.sync_listings()
    except ShopeeTokenExpired as exc:
        logger.warning("Shopee sync skipped: exported token expired", error=str(exc))


def tiktok_service(http_client: Any) -> Any:
    """TikTokSyncService over the exported credentials, or None if not exported."""
    from tiny_mirror.infrastructure.external.marketplace_credentials import (
        MarketplaceCredentials,
    )
    from tiny_mirror.infrastructure.external.tiktok_shop_client import TikTokShopClient
    from tiny_mirror.services.tiktok_sync_service import TikTokSyncService

    creds = MarketplaceCredentials(settings.marketplace_credentials_file)
    if http_client is None or creds.section("tiktok_shop") is None:
        return None
    return TikTokSyncService(TikTokShopClient(http_client, creds))


async def tiktok_sync_job(http_client: Any, what: str) -> None:
    """TikTok Shop orders (hourly, by update time) or listings (daily). Read-only.
    An expired exported token skips the run: OpenClaw refreshes it, never us."""
    from tiny_mirror.infrastructure.external.tiktok_shop_client import TikTokTokenExpired

    service = tiktok_service(http_client)
    if service is None:
        logger.debug("TikTok sync skipped: credentials not exported")
        return
    try:
        if what == "orders":
            await service.sync_orders(updated_hours=settings.sync_tiktok_orders_updated_hours)
        else:
            await service.sync_listings()
    except TikTokTokenExpired as exc:
        logger.warning("TikTok sync skipped: exported token expired", error=str(exc))


def magalu_service(http_client: Any) -> Any:
    """MagaluSyncService over the exported credentials, or None if not exported."""
    from tiny_mirror.infrastructure.external.magalu_client import MagaluClient
    from tiny_mirror.infrastructure.external.marketplace_credentials import (
        MarketplaceCredentials,
    )
    from tiny_mirror.services.magalu_sync_service import MagaluSyncService

    creds = MarketplaceCredentials(settings.marketplace_credentials_file)
    if http_client is None or creds.section("magalu") is None:
        return None
    return MagaluSyncService(MagaluClient(http_client, creds))


async def magalu_sync_job(http_client: Any, what: str) -> None:
    """Magalu orders (hourly, by update time) or listings (daily). Read-only.
    An expired/refused exported token skips the run: OpenClaw renews it, never us."""
    from tiny_mirror.infrastructure.external.magalu_client import MagaluTokenExpired

    service = magalu_service(http_client)
    if service is None:
        logger.debug("Magalu sync skipped: credentials not exported")
        return
    try:
        if what == "orders":
            await service.sync_orders(updated_hours=settings.sync_magalu_orders_updated_hours)
        else:
            await service.sync_listings()
    except MagaluTokenExpired as exc:
        logger.warning("Magalu sync skipped: exported token expired", error=str(exc))


async def flex_calibration_job(http_client: Any, ml_token_service: Any) -> None:
    """Weekly: refresh ``ml_flex_fee_calibration`` (real commission + freight per
    Flex MLB) from settled orders + shipment costs. Fulfillment is untouched.
    No-op without ML credentials."""
    if ml_token_service is None or http_client is None:
        logger.debug("flex calibration skipped: ML token / http not configured")
        return

    from tiny_mirror.config import settings
    from tiny_mirror.services.flex_fee_calibration_service import FlexFeeCalibrationService

    logger.info("flex calibration job started")
    service = FlexFeeCalibrationService(
        token_service=ml_token_service,
        http_client=http_client,
        ml_user_id=settings.ml_user_id,
    )
    stats = await service.recalibrate(
        days=settings.sync_flex_calibration_days,
        max_shipments=settings.sync_flex_calibration_max_shipments,
    )
    logger.info("flex calibration job completed", **stats)


async def ml_panel_scrape_job(http_client: Any) -> None:
    """Hourly: scrape da verdade do PAINEL de promoções (candidatas) — a API
    oficial serve sugestões defasadas/ausentes. No-op sem cookie jar."""
    from tiny_mirror.config import settings

    if not settings.ml_panel_cookie_jar or http_client is None:
        logger.debug("ml panel scrape skipped: cookie jar not configured")
        return
    from tiny_mirror.services.ml_panel_scrape_service import (
        MLPanelScrapeService,
        PanelSessionExpired,
    )

    service = MLPanelScrapeService(
        http_client=http_client,
        cookie_jar_path=settings.ml_panel_cookie_jar,
        ml_user_id=settings.ml_user_id,
    )
    try:
        stats = await service.run_sweep(max_pages=settings.ml_panel_scrape_max_pages)
        logger.info("ml panel scrape job completed", **stats)
    except PanelSessionExpired as exc:
        # O probe do host (ml_panel_probe.sh) é quem alerta no Telegram; aqui só
        # logamos alto e mantemos os dados antigos (overlay degrada pro valor da API
        # conforme o scraped_at envelhece).
        logger.error("ml_panel_session_expired", error=str(exc))


async def ml_promo_resubscribe_job(http_client: Any, ml_token_service: Any) -> None:
    """Every few minutes: drive the re-subscribe queue. For each due
    ml_promo_resubscribe_jobs row, check the listing's eligible promos and
    re-enroll at the target price as soon as the offer reappears as a candidate
    (raising a promo price = exit + re-enroll, and the ML lags re-suggesting).
    No-op without ML credentials."""
    if ml_token_service is None or http_client is None:
        logger.debug("ML promo resubscribe skipped: ML token / http not configured")
        return

    from tiny_mirror.services.ml_promotion_service import MLPromotionService
    from tiny_mirror.services.ml_resubscribe_service import ResubscribeService

    promo_service = MLPromotionService(token_service=ml_token_service, http_client=http_client)
    service = ResubscribeService(
        promotion_service=promo_service,
        poll_interval_seconds=settings.ml_promo_resubscribe_poll_interval_seconds,
    )
    async with AsyncSessionLocal() as session:
        stats = await service.process_due(session)
    # Only log when there was anything in the queue — keeps the every-5-min
    # cron from spamming the stream when idle.
    if stats.get("due"):
        logger.info("ML promo resubscribe job completed", **stats)


async def ml_token_keepalive_job(ml_token_service: Any) -> None:
    """A cada 5 min: renova o token ML antes de o cache do Redis vencer. Nunca propaga."""
    if ml_token_service is None:
        return
    try:
        await ml_token_service.keep_fresh()
    except Exception as exc:
        logger.error("ML token keepalive failed", error=str(exc))


async def ml_webhook_process_job(http_client: Any, ml_token_service: Any) -> None:
    """A cada minuto: processa as notificações push do ML pendentes
    (ml_webhook_notifications), re-sincronizando as promoções dos anúncios
    afetados — Disponíveis/Inscritas quase em tempo real. No-op sem credenciais."""
    if ml_token_service is None or http_client is None:
        logger.debug("ML webhook process skipped: ML token / http not configured")
        return

    from tiny_mirror.services.catalog_status_sync_service import CatalogStatusSyncService
    from tiny_mirror.services.ml_promotion_service import MLPromotionService
    from tiny_mirror.services.ml_webhook_processor import WebhookProcessor

    promo_service = MLPromotionService(token_service=ml_token_service, http_client=http_client)
    catalog_service = CatalogStatusSyncService(
        token_service=ml_token_service, http_client=http_client
    )
    processor = WebhookProcessor(
        promotion_service=promo_service,
        catalog_service=catalog_service,
        token_service=ml_token_service,
        http_client=http_client,
    )
    async with AsyncSessionLocal() as session:
        stats = await processor.process_pending(
            session, retention_days=settings.ml_webhook_retention_days
        )
    if stats.get("pending"):
        logger.info("ML webhook process job completed", **stats)


async def fulfillment_reception_scan_job(ml_client: MercadoLivreAPIClient) -> None:
    """Poll ML INBOUND_RECEPTION and mark pending fulfillment transfers as received."""
    from tiny_mirror.services.fulfillment_reception_service import FulfillmentReceptionService

    logger.info("Fulfillment reception scan job started")
    try:
        service = FulfillmentReceptionService(ml_client=ml_client)
        result = await service.scan_and_reconcile()
        # Drain stale phantoms after crediting commits — only never-materialised
        # rows remain pending at this point (see drain_stale_phantoms docstring).
        drained = await service.drain_stale_phantoms()
        logger.info(
            "Fulfillment reception scan job completed",
            skus_scanned=result.skus_scanned,
            transfers_received=result.transfers_received,
            phantoms_drained=drained,
            errors=len(result.errors),
        )
    except Exception as exc:
        logger.error("Fulfillment reception scan job failed", error=str(exc))


# ---------------------------------------------------------------------------
# Convenience for the order_sync_service which still imports from here.
# ---------------------------------------------------------------------------

# Compatibility re-export: order_sync_service used to import setup_scheduler
# from this module's older stub. Keep nothing extra public — the lifespan
# is the single entry point.
__all__ = [
    "TOKEN_ROTATION_MAX_RETRIES",
    "TOKEN_ROTATION_RETRY_DELAY_SECONDS",
    "check_and_trigger_initial_sync",
    "fulfillment_reception_scan_job",
    "manual_status_sync_job",
    "ml_listings_sync_job",
    "ml_promo_mirror_sweep_job",
    "ml_promo_recompute_job",
    "ml_promo_resubscribe_job",
    "ml_token_keepalive_job",
    "ml_webhook_process_job",
    "orders_reconciliation_job",
    "orders_sync_job",
    "products_sync_job",
    "purchase_orders_sync_job",
    "sale_buckets_refresh_job",
    "setup_scheduler",
    "shutdown_scheduler",
    "stock_full_sync_job",
    "stock_history_sync_job",
    "sync_log_watchdog_job",
    "token_rotation_job",
]
