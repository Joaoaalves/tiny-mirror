"""ML listing sync service.

Fetches all active ML listings for the configured seller, extracts the
seller SKU (from the SELLER_SKU attribute), logistic type, and
inventory_id, then writes a clean snapshot to ml_listings /
ml_listing_variations. The tables are fully replaced on each run.

This lets the rest of the codebase look up MLB IDs by SKU from the DB
instead of calling the ML search API on every stock sync.
"""

from __future__ import annotations

from typing import Any

import structlog

from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.infrastructure.external.mercadolivre_client import MercadoLivreAPIClient
from tiny_mirror.infrastructure.repositories.ml_listing_repository import MLListingRepository
from tiny_mirror.infrastructure.repositories.sync_log_repository import SyncLogRepository

logger = structlog.get_logger(__name__)

_BATCH_SIZE = 20
_PAGE_SIZE = 100


class MLListingSyncService:
    def __init__(self, ml_client: MercadoLivreAPIClient) -> None:
        self._ml = ml_client

    async def run_sync(self, sync_log_id: int) -> None:
        logger.info("ML listings sync started", sync_log_id=sync_log_id)

        # 1. Collect all MLB IDs across all statuses (paginated).
        all_mlb_ids = await self._fetch_all_item_ids()
        logger.info("ML listings fetched", count=len(all_mlb_ids))

        # 2. Batch-fetch item details (20 per call) and build DB rows.
        listings: list[dict[str, Any]] = []
        variations: list[dict[str, Any]] = []
        items_processed = 0
        items_failed = 0

        for i in range(0, len(all_mlb_ids), _BATCH_SIZE):
            batch = all_mlb_ids[i : i + _BATCH_SIZE]
            try:
                items = await self._ml.batch_get_items(batch)
            except Exception as exc:
                # 2026-11-30: o multiget /items?ids= passou a responder 403
                # "ResourceDeprecated" em parte dos lotes (104/704 anúncios caíram
                # do espelho, que é substituído inteiro a cada sync). /items/{id}
                # segue respondendo — busca o lote item a item.
                logger.warning(
                    "ML batch item fetch failed, fetching items one by one",
                    offset=i,
                    batch_size=len(batch),
                    error=str(exc),
                )
                items = []
                for mlb_id in batch:
                    try:
                        items.append(await self._ml.get_item(mlb_id))
                    except Exception as item_exc:
                        logger.warning(
                            "ML item fetch failed, listing skipped",
                            mlb_id=mlb_id,
                            error=str(item_exc),
                        )
                        items_failed += 1

            for item in items:
                mlb_id = item.get("id") or ""
                if not mlb_id:
                    continue

                sku = _extract_seller_sku(item)
                shipping = item.get("shipping") or {}
                logistic_type = shipping.get("logistic_type")
                inventory_id = item.get("inventory_id")
                item_variations = item.get("variations") or []
                has_variations = bool(item_variations)

                # secure_thumbnail é a URL https; thumbnail é http. Preferimos
                # a https pra não dar mixed-content no dashboard. Quando o ML
                # só devolve a http (acontece no multiget /items), forçamos o
                # scheme — o host mlstatic.com serve o mesmo path em https.
                thumbnail = item.get("secure_thumbnail") or item.get("thumbnail") or None
                if thumbnail and thumbnail.startswith("http://"):
                    thumbnail = "https://" + thumbnail[len("http://") :]

                # item_relations = vínculo catálogo↔tradicional. Guardamos só
                # os MLB ids relacionados; vazio = anúncios independentes.
                linked_mlb_ids = [
                    rel["id"]
                    for rel in (item.get("item_relations") or [])
                    if isinstance(rel, dict) and rel.get("id")
                ]

                listings.append(
                    {
                        "mlb_id": mlb_id,
                        "sku": sku,
                        "logistic_type": logistic_type,
                        "status": item.get("status"),
                        "available_quantity": item.get("available_quantity"),
                        "inventory_id": inventory_id if not has_variations else None,
                        "has_variations": has_variations,
                        "title": (item.get("title") or "")[:500] or None,
                        "thumbnail": thumbnail,
                        "permalink": item.get("permalink") or None,
                        "price": item.get("price"),
                        "linked_mlb_ids": linked_mlb_ids,
                    }
                )

                for var in item_variations:
                    var_id = var.get("id")
                    if not var_id:
                        continue
                    # The per-variation seller SKU is NOT in the item/variation
                    # attributes — only in /user-products/{user_product_id}.
                    # Without it, variation children (e.g. the 4 colours of a
                    # neon folder) are invisible to every sku-keyed query.
                    var_sku: str | None = None
                    upid = var.get("user_product_id")
                    if upid:
                        try:
                            user_product = await self._ml.get_user_product(str(upid))
                            var_sku = _extract_user_product_sku(user_product)
                        except Exception as exc:
                            logger.warning(
                                "user-product fetch failed, variation SKU left null",
                                mlb_id=mlb_id,
                                user_product_id=upid,
                                error=str(exc),
                            )
                    variations.append(
                        {
                            "mlb_id": mlb_id,
                            "variation_id": int(var_id),
                            "inventory_id": var.get("inventory_id"),
                            "sku": var_sku,
                            "available_quantity": var.get("available_quantity"),
                        }
                    )

                items_processed += 1

        # 3. Replace all rows in one transaction.
        async with AsyncSessionLocal() as session:
            await MLListingRepository(session).replace_all(listings, variations)

        logger.info(
            "ML listings sync completed",
            sync_log_id=sync_log_id,
            listings=len(listings),
            variations=len(variations),
            items_processed=items_processed,
            items_failed=items_failed,
        )

        # 4. Mark sync_log as completed.
        async with AsyncSessionLocal() as log_session:
            await SyncLogRepository(log_session).update_sync_log_complete(
                sync_log_id,
                items_processed=items_processed,
                items_failed=items_failed,
            )

    async def _fetch_all_item_ids(self) -> list[str]:
        all_ids: list[str] = []
        scroll_id: str | None = None
        while True:
            ids, _total, scroll_id = await self._ml.list_all_item_ids(
                scroll_id=scroll_id, limit=_PAGE_SIZE
            )
            all_ids.extend(ids)
            if not ids or not scroll_id:
                break
        return all_ids


def _extract_seller_sku(item: dict[str, Any]) -> str | None:
    """Extract SELLER_SKU from the item's attributes array."""
    for attr in item.get("attributes") or []:
        if attr.get("id") == "SELLER_SKU":
            value = attr.get("value_name") or ""
            return value if value else None
    return None


def _extract_user_product_sku(user_product: dict[str, Any]) -> str | None:
    """Extract SELLER_SKU from a ``/user-products`` payload.

    The shape differs from the item attributes: the value lives at
    ``attributes[id=SELLER_SKU].values[0].name`` (not ``value_name``).
    """
    for attr in user_product.get("attributes") or []:
        if attr.get("id") == "SELLER_SKU":
            values = attr.get("values") or []
            if values:
                name = values[0].get("name") or ""
                return name or None
    return None
