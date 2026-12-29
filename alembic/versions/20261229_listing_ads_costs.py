"""What each listing spent on ads in the last 30 days, part of its margin."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "listing_ads_costs"
down_revision = "promo_suggestions"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ml_listing_ads_costs",
        sa.Column("mlb_id", sa.String(20), primary_key=True),
        sa.Column("cost", sa.Numeric(12, 2), nullable=False),
        sa.Column("date_from", sa.Date, nullable=False),
        sa.Column("date_to", sa.Date, nullable=False),
        sa.Column(
            "fetched_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    )


def downgrade() -> None:
    op.drop_table("ml_listing_ads_costs")
