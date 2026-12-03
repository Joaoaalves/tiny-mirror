"""Unit coverage for the ``blank_sku_unique_indexes`` migration.

The index swap itself needs Postgres (``tests/e2e/test_e2e_blank_sku.py``).
Here we pin the contract: chained after the current head, both unique indexes
exclude ``sku = ''`` (products keeps its ``situation IN ('A','I')`` scope),
and downgrade restores the previous definitions.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from tiny_mirror.infrastructure.orm.models import ProductORM, StockORM

pytestmark = pytest.mark.unit

_MIGRATION = (
    Path(__file__).resolve().parents[2]
    / "alembic"
    / "versions"
    / "20261203_blank_sku_unique_indexes.py"
)


@pytest.fixture(scope="module")
def migration() -> ModuleType:
    spec = importlib.util.spec_from_file_location("blank_sku_unique_indexes", _MIGRATION)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _RecordingOp:
    def __init__(self) -> None:
        self.executed: list[str] = []

    def execute(self, stmt: Any) -> None:
        self.executed.append(str(stmt))


def _run(migration: ModuleType, monkeypatch: pytest.MonkeyPatch, step: str) -> list[str]:
    fake = _RecordingOp()
    monkeypatch.setattr(migration, "op", fake)
    getattr(migration, step)()
    return fake.executed


def test_chains_after_panel_promos(migration: ModuleType) -> None:
    assert migration.revision == "blank_sku_unique_indexes"
    assert migration.down_revision == "panel_promos_unique_promo_id"


def test_unique_indexes_skip_blank_sku(migration: ModuleType) -> None:
    assert "sku <> ''" in migration.PRODUCTS_UNIQUE_SQL
    assert "situation IN ('A','I')" in migration.PRODUCTS_UNIQUE_SQL
    assert migration.STOCK_UNIQUE_SQL.endswith("WHERE sku <> ''")


def test_upgrade_drops_before_recreating(
    migration: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    executed = _run(migration, monkeypatch, "upgrade")
    assert executed.index("DROP INDEX IF EXISTS uq_products_sku") < executed.index(
        migration.PRODUCTS_UNIQUE_SQL
    )
    assert executed.index("DROP INDEX IF EXISTS uq_stock_sku") < executed.index(
        migration.STOCK_UNIQUE_SQL
    )
    assert "ALTER TABLE stock DROP CONSTRAINT IF EXISTS uq_stock_sku" in executed


def test_downgrade_restores_previous_indexes(
    migration: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    executed = _run(migration, monkeypatch, "downgrade")
    assert migration.PRODUCTS_PREVIOUS_SQL in executed
    assert migration.STOCK_PREVIOUS_SQL in executed
    assert all("sku <> ''" not in sql for sql in executed)


@pytest.mark.parametrize(
    ("table", "predicate"),
    [
        (ProductORM.__table__, "situation IN ('A','I') AND sku <> ''"),
        (StockORM.__table__, "sku <> ''"),
    ],
)
def test_orm_declares_the_partial_unique_index(table: Any, predicate: str) -> None:
    index = next(i for i in table.indexes if i.name == f"uq_{table.name}_sku")
    assert index.unique is True
    assert str(index.dialect_options["postgresql"]["where"]) == predicate
    assert table.c.sku.unique is not True
