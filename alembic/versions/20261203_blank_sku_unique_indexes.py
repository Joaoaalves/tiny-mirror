"""Leave blank SKUs out of the SKU unique indexes on products and stock.

Tiny allows products without a code. ``products.sku`` and ``stock.sku`` are
NOT NULL, so such products arrive as ``''``, and only one of them fits under
``uq_products_sku`` / ``uq_stock_sku``: every other one fails its upsert with
``Key (sku)=() already exists`` and lands in the ``*.item`` DLQ on every
nightly sync (29 products + 1 stock row on 2026-12-02, 111 + 7 queued).

Both upserts conflict on the Tiny id (``tiny_id`` / ``product_tiny_id``), never
on ``sku``, so narrowing the unique indexes to non-blank SKUs changes no write
path; the catalog stays unique for every real SKU. The tables are small
(~3k rows), so the swap runs inside the migration transaction.
"""

from __future__ import annotations

from alembic import op

revision = "blank_sku_unique_indexes"
down_revision = "panel_promos_unique_promo_id"
branch_labels = None
depends_on = None

PRODUCTS_UNIQUE_SQL = (
    "CREATE UNIQUE INDEX uq_products_sku ON products (sku) "
    "WHERE situation IN ('A','I') AND sku <> ''"
)
STOCK_UNIQUE_SQL = "CREATE UNIQUE INDEX uq_stock_sku ON stock (sku) WHERE sku <> ''"

PRODUCTS_PREVIOUS_SQL = (
    "CREATE UNIQUE INDEX uq_products_sku ON products (sku) WHERE situation IN ('A','I')"
)
STOCK_PREVIOUS_SQL = "CREATE UNIQUE INDEX uq_stock_sku ON stock (sku)"


def upgrade() -> None:
    op.execute("DROP INDEX IF EXISTS uq_products_sku")
    op.execute(PRODUCTS_UNIQUE_SQL)
    op.execute("ALTER TABLE stock DROP CONSTRAINT IF EXISTS uq_stock_sku")
    op.execute("DROP INDEX IF EXISTS uq_stock_sku")
    op.execute(STOCK_UNIQUE_SQL)


def downgrade() -> None:
    # Fails while two blank-SKU rows exist; that is the state this revision allows.
    op.execute("DROP INDEX IF EXISTS uq_stock_sku")
    op.execute(STOCK_PREVIOUS_SQL)
    op.execute("DROP INDEX IF EXISTS uq_products_sku")
    op.execute(PRODUCTS_PREVIOUS_SQL)
