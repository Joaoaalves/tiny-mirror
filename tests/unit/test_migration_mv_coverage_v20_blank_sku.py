"""Unit coverage for the ``mv_coverage_v20_blank_sku`` migration.

The refresh itself needs Postgres (``tests/e2e/test_e2e_mv_coverage_blank_sku.py``).
Here we pin the contract: chained after ``blank_sku_unique_indexes``, the
only change from v19 is the blank-SKU filter in ``non_kit``, the unique index
CONCURRENTLY needs is recreated, and downgrade restores v19 verbatim.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

pytestmark = pytest.mark.unit

_VERSIONS = Path(__file__).resolve().parents[2] / "alembic" / "versions"


def _load(name: str, filename: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, _VERSIONS / filename)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def migration() -> ModuleType:
    return _load("mv_coverage_v20_blank_sku", "20261208_mv_coverage_v20_blank_sku.py")


@pytest.fixture(scope="module")
def v19() -> ModuleType:
    return _load("mv_coverage_v19_slim", "20261124_mv_coverage_v19_slim.py")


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


def test_chains_after_blank_sku_unique_indexes(migration: ModuleType) -> None:
    assert migration.revision == "mv_coverage_v20_blank_sku"
    assert migration.down_revision == "blank_sku_unique_indexes"


def test_only_change_from_v19_is_the_blank_sku_filter(
    migration: ModuleType, v19: ModuleType
) -> None:
    v20_sql = migration.CREATE_MV_COVERAGE
    assert "AND p.sku <> ''" in v20_sql
    assert "AND p.sku <> ''" not in v19._CREATE_MV_COVERAGE
    assert v20_sql.replace("      AND p.sku <> ''\n", "") == v19._CREATE_MV_COVERAGE


def test_upgrade_recreates_view_with_unique_sku_index(
    migration: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    executed = _run(migration, monkeypatch, "upgrade")
    assert executed[0] == "DROP MATERIALIZED VIEW IF EXISTS mv_coverage;"
    assert executed[1] == migration.CREATE_MV_COVERAGE
    assert "CREATE UNIQUE INDEX mv_coverage_sku ON mv_coverage (sku);" in executed
    assert "GRANT SELECT ON mv_coverage TO tiny_readonly;" in executed
    assert any("v20" in stmt for stmt in executed if stmt.startswith("COMMENT"))


def test_downgrade_restores_v19(
    migration: ModuleType, v19: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    executed = _run(migration, monkeypatch, "downgrade")
    assert executed[1] == v19._CREATE_MV_COVERAGE
    assert "CREATE UNIQUE INDEX mv_coverage_sku ON mv_coverage (sku);" in executed


def test_build_refuses_unexpected_v19_shape(migration: ModuleType) -> None:
    with pytest.raises(RuntimeError, match="exactly once"):
        migration._build_v20_sql("SELECT 1")
