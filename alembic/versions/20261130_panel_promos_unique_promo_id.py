"""ml_panel_promos: unique per (mlb, name, campaign id) instead of (mlb, name).

Several SMART campaigns of one listing share the panel's generic name
("Com redução de tarifas") and differ only by campaign id (P-MLB…). Unique on
(mlb_id, promo_name) kept just one of them, so the others could not be matched
to their API candidate by promotion_id. The table is rewritten per listing on
every sweep (DELETE + INSERT), so swapping the constraint is safe.
"""

from __future__ import annotations

from alembic import op

revision = "panel_promos_unique_promo_id"
down_revision = "products_sku_index"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint("uq_ml_panel_promos_mlb_name", "ml_panel_promos", type_="unique")
    op.create_unique_constraint(
        "uq_ml_panel_promos_mlb_name_promo",
        "ml_panel_promos",
        ["mlb_id", "promo_name", "promo_id"],
    )


def downgrade() -> None:
    op.drop_constraint("uq_ml_panel_promos_mlb_name_promo", "ml_panel_promos", type_="unique")
    op.execute(
        "DELETE FROM ml_panel_promos a USING ml_panel_promos b "
        "WHERE a.mlb_id = b.mlb_id AND a.promo_name = b.promo_name AND a.id > b.id"
    )
    op.create_unique_constraint(
        "uq_ml_panel_promos_mlb_name", "ml_panel_promos", ["mlb_id", "promo_name"]
    )
