"""mv_coverage v20 — leave products without a SKU out of the view.

``blank_sku_unique_indexes`` (03/12/2026) let several active products mirror
with ``sku = ''``. mv_coverage is keyed by SKU (``mv_coverage_sku`` is the
unique index REFRESH ... CONCURRENTLY needs), so the second blank row broke
every refresh from 03/12 23:00 on and froze the stock shown in Reposição and
SKUs. A product without a SKU cannot be matched to sales, listings or the
dashboard anyway, so the view skips it. Every column keeps the v19 formula.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Any

from alembic import op

revision = "mv_coverage_v20_blank_sku"
down_revision = "blank_sku_unique_indexes"
branch_labels = None
depends_on = None

_V19_FILTER_TAIL = "      AND p.sku !~ '^[0-9]'\n"
_V20_FILTER_TAIL = _V19_FILTER_TAIL + "      AND p.sku <> ''\n"


def _load_v19() -> Any:
    path = Path(__file__).with_name("20261124_mv_coverage_v19_slim.py")
    spec = importlib.util.spec_from_file_location("mv_coverage_v19", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _build_v20_sql(v19_sql: str) -> str:
    if v19_sql.count(_V19_FILTER_TAIL) != 1:
        raise RuntimeError("v19 non_kit filter not found exactly once")
    return v19_sql.replace(_V19_FILTER_TAIL, _V20_FILTER_TAIL)


_V19 = _load_v19()
CREATE_MV_COVERAGE = _build_v20_sql(_V19._CREATE_MV_COVERAGE)


def upgrade() -> None:
    _recreate(CREATE_MV_COVERAGE, "v20 — products without a SKU left out; v19 math unchanged")


def downgrade() -> None:
    _recreate(
        _V19._CREATE_MV_COVERAGE,
        "v19 — slimmed: only columns with live readers; v18 math unchanged",
    )


def _recreate(create_sql: str, comment: str) -> None:
    op.execute("DROP MATERIALIZED VIEW IF EXISTS mv_coverage;")
    op.execute(create_sql)
    op.execute("CREATE UNIQUE INDEX mv_coverage_sku ON mv_coverage (sku);")
    op.execute("GRANT SELECT ON mv_coverage TO tiny_readonly;")
    op.execute(f"COMMENT ON MATERIALIZED VIEW mv_coverage IS '{comment}';")
