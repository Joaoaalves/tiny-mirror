"""Changes to promotions prepared for the user to confirm at once, and how each one went."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "promo_plans"
down_revision = "promo_discount_limits"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ml_promo_plans",
        sa.Column("id", sa.String(32), primary_key=True),
        sa.Column("requester", sa.String(120), nullable=False),
        sa.Column("title", sa.String(160), nullable=False),
        sa.Column("status", sa.String(16), nullable=False, server_default="draft"),
        sa.Column("campaign_name", sa.String(120), nullable=True),
        sa.Column("campaign_start", sa.Date, nullable=True),
        sa.Column("campaign_end", sa.Date, nullable=True),
        sa.Column("campaign_id", sa.String(40), nullable=True),
        sa.Column("left_out", JSONB, nullable=False, server_default="[]"),
        sa.Column("error", sa.Text, nullable=True),
        sa.Column("decided_by", sa.String(120), nullable=True),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.CheckConstraint(
            "status IN ('draft', 'running', 'interrupted', 'done', 'cancelled', 'failed')",
            name="status",
        ),
    )
    op.create_index(
        "ix_ml_promo_plans_requester", "ml_promo_plans", ["requester", sa.text("created_at DESC")]
    )
    op.create_table(
        "ml_promo_plan_items",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column(
            "plan_id",
            sa.String(32),
            sa.ForeignKey("ml_promo_plans.id", ondelete="CASCADE"),
            nullable=False,
            index=True,
        ),
        sa.Column("action", sa.String(16), nullable=False),
        sa.Column("mlb_id", sa.String(20), nullable=False),
        sa.Column("sku", sa.String(120), nullable=True),
        sa.Column("title", sa.Text, nullable=True),
        sa.Column("promo_type", sa.String(40), nullable=True),
        # Empty for the campaign this same plan creates.
        sa.Column("promo_id", sa.String(80), nullable=True),
        sa.Column("promo_name", sa.Text, nullable=True),
        sa.Column("price_before", sa.Numeric(12, 2), nullable=False),
        sa.Column("price", sa.Numeric(12, 2), nullable=True),
        sa.Column("discount_pct", sa.SmallInteger, nullable=True),
        sa.Column("margin", sa.Numeric(12, 2), nullable=True),
        sa.Column("margin_pct", sa.Numeric(7, 2), nullable=True),
        sa.Column("limits", JSONB, nullable=True),
        sa.Column("status", sa.String(16), nullable=False, server_default="waiting"),
        sa.Column("message", sa.Text, nullable=True),
        sa.CheckConstraint("status IN ('waiting', 'sent', 'failed')", name="status"),
    )


def downgrade() -> None:
    op.drop_table("ml_promo_plan_items")
    op.drop_table("ml_promo_plans")
