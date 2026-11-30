"""Casamento candidata da API ↔ linha do painel (``_find_panel_row``)."""

from __future__ import annotations

import pytest

from tiny_mirror.api.routers.ml_promotions import _find_panel_row

pytestmark = pytest.mark.unit


def test_promotion_id_wins_over_generic_panel_name() -> None:
    smart = {"promo_name": "Com redução de tarifas", "final_price": 188.99}
    found = _find_panel_row(
        ["MLB4406743011"],
        "P-MLB18267030",
        "campanha consultor",
        {("MLB4406743011", "P-MLB18267030"): smart},
        {},
    )
    assert found is smart


def test_falls_back_to_name_when_id_is_unknown() -> None:
    row = {"promo_name": "Dezembro da OFFSHOP"}
    found = _find_panel_row(
        ["MLB1"],
        "C-MLB0",
        "dezembro da offshop",
        {},
        {("MLB1", "dezembro da offshop"): row},
    )
    assert found is row


def test_linked_twin_matches_by_id() -> None:
    row = {"promo_name": "Black Friday"}
    found = _find_panel_row(
        ["MLB1", "MLB2"],
        "P-MLB17911004",
        "black friday 2026",
        {("MLB2", "P-MLB17911004"): row},
        {},
    )
    assert found is row


def test_no_match_returns_none() -> None:
    assert _find_panel_row(["MLB1"], None, "x", {}, {}) is None
