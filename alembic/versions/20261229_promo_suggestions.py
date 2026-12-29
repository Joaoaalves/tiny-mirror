"""Rules that trigger promotion suggestions, and the suggestions the user dismissed."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "promo_suggestions"
down_revision = "promo_margin_rules"
branch_labels = None
depends_on = None

_RULES = "ml_promo_margin_rules"
_NEW_RULES = (
    ("dispute_enabled", sa.Boolean, "true"),
    ("idle_enabled", sa.Boolean, "true"),
    ("idle_days", sa.Integer, "30"),
    ("burn_off_enabled", sa.Boolean, "true"),
    ("min_stock", sa.Integer, "3"),
)


def upgrade() -> None:
    for name, column_type, default in _NEW_RULES:
        op.add_column(
            _RULES,
            sa.Column(name, column_type, nullable=False, server_default=sa.text(default)),
        )
    op.create_table(
        "ml_promo_suggestion_dismissals",
        sa.Column("mlb_id", sa.String(20), primary_key=True),
        sa.Column("reason", sa.String(20), primary_key=True),
        sa.Column("dismissed_by", sa.String(120), nullable=False),
        sa.Column(
            "dismissed_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )


def downgrade() -> None:
    op.drop_table("ml_promo_suggestion_dismissals")
    for name, _, _ in reversed(_NEW_RULES):
        op.drop_column(_RULES, name)
