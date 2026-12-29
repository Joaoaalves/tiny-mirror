"""ml_promo_margin_rules: minimum promotion margins set by the user.

Every change is a new row, so the latest one is in force and the rest is history.
Starts empty: without rules no promotion is refused.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "promo_margin_rules"
down_revision = "mv_coverage_v20_blank_sku"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ml_promo_margin_rules",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("min_margin_pct", sa.Numeric(5, 2), nullable=True),
        sa.Column("burn_off_min_margin_pct", sa.Numeric(5, 2), nullable=True),
        sa.Column("created_by", sa.String(120), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    )


def downgrade() -> None:
    op.drop_table("ml_promo_margin_rules")
