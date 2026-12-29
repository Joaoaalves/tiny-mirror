"""How deep a discount may go: the general limits and the ones set for a single listing."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "promo_discount_limits"
down_revision = "listing_ads_costs"
branch_labels = None
depends_on = None

_RULES = "ml_promo_margin_rules"
_DISCOUNTS = (
    "discount_pct",
    "max_discount_pct",
    "burn_off_discount_pct",
    "burn_off_max_discount_pct",
)


def upgrade() -> None:
    for name in _DISCOUNTS:
        op.add_column(_RULES, sa.Column(name, sa.Numeric(5, 2), nullable=True))
    op.create_table(
        "ml_promo_listing_limits",
        sa.Column("mlb_id", sa.String(20), primary_key=True),
        sa.Column("discount_pct", sa.Numeric(5, 2), nullable=False),
        sa.Column("max_discount_pct", sa.Numeric(5, 2), nullable=False),
        sa.Column("min_margin_pct", sa.Numeric(5, 2), nullable=False),
        sa.Column("updated_by", sa.String(120), nullable=False),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    )


def downgrade() -> None:
    op.drop_table("ml_promo_listing_limits")
    for name in reversed(_DISCOUNTS):
        op.drop_column(_RULES, name)
