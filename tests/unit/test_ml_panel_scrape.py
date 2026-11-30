"""Unit tests do parser do painel de promoções (ml_panel_scrape_service).

A fixture reproduz a estrutura REAL do JSON embutido (__NORDIC_RENDERING_CTX__
→ brickTree → promotionList{promotionBoxes,collapsibleRows}) observada em
2026-07-10, incluindo a banca SMART ("Reduzimos R$ X") em segments.
"""

from __future__ import annotations

import json
from decimal import Decimal

import pytest

from tiny_mirror.services.ml_panel_scrape_service import (
    _money,
    extract_ctx,
    parse_page,
)

pytestmark = pytest.mark.unit

SELLER = "MLB227584372"


def _txt(content: str, secondary: str | None = None) -> dict:
    line: dict = {"primaryText": {"content": content}}
    if secondary is not None:
        line["secondaryText"] = {"content": secondary}
    return {"lines": [line]}


def _row(
    name: str,
    *,
    badge: str | None = None,
    vig: str = "7 a 12/jul",
    chip: str | None = None,
    desc_rs: str = "R$ 3",
    desc_pct: str = "(5%)",
    sugerido: bool = True,
    final: str = "R$ 56,86",
    recebe: str = "R$\xa042,57",
    tarifa: str = "-R$\xa06,54",
    envio: str = "-R$\xa07,75",
    reduzimos: str | None = None,
    action: str = "Participar",
    is_coupon: bool = False,
) -> dict:
    col0 = {"lines": [{"primaryText": {"content": name}}]}
    if badge:
        col0["lines"].append({"primaryText": {"content": badge}})
    col1 = {"lines": [{"primaryText": {"content": vig}}]}
    if chip:
        col1["lines"].append({"primaryText": {"content": chip}})
    col2 = {
        "lines": [{"primaryText": {"content": desc_rs}, "secondaryText": {"content": desc_pct}}]
    }
    if sugerido:
        col2["lines"].append({"primaryText": {"content": "Desconto sugerido"}})
    col4_lines = [
        {
            "type": "charges",
            "totalCharges": {
                "title": "Você recebe",
                "value": recebe,
                "detail": {
                    "rows": [
                        {"label": "Preço*", "value": final},
                        {"label": "Tarifa de venda", "value": tarifa, "description": "Clássico"},
                        {"label": "Custo de envio Full", "value": envio},
                        {"label": "Você recebe", "value": recebe},
                    ]
                },
            },
        }
    ]
    if reduzimos:
        col4_lines.append(
            {
                "segments": [
                    {"content": "Reduzimos "},
                    {"content": f"R$ {reduzimos}"},
                    {"content": " das suas tarifas por cada venda"},
                ]
            }
        )
    return {
        "isEmptyState": False,
        "isCoupon": is_coupon,
        "columns": [
            col0,
            col1,
            col2,
            _txt(final),
            {"lines": col4_lines},
            {"lines": [{"text": action}]},
        ],
    }


def _page(mlb: str, boxes: list, collapsible: list) -> str:
    ctx = {
        "appProps": {
            "pageProps": {
                "brickTree": {
                    "bricks": [
                        {
                            "data": {"tracks": [{"event_data": {"items": [{"item_id": mlb}]}}]},
                            "bricks": [
                                {
                                    "data": {
                                        "promotionList": {
                                            "promotionBoxes": boxes,
                                            "collapsibleRows": collapsible,
                                        }
                                    }
                                }
                            ],
                        },
                        {"data": {"seller": SELLER}},
                    ]
                }
            }
        }
    }
    return (
        '<html><script id="__NORDIC_RENDERING_CTX__" nonce="x">_n.ctx.r='
        + json.dumps(ctx, ensure_ascii=False)
        + ";_n.ctx.r.assets=1</script></html>"
    )


def test_money_parser() -> None:
    assert _money("R$ 56,86") == Decimal("56.86")
    assert _money("R$\xa042,57") == Decimal("42.57")
    assert _money("-R$\xa06,54") == Decimal("6.54")
    assert _money("R$ 19") == Decimal("19")
    assert _money("R$ 1.057,00") == Decimal("1057.00")
    assert _money("Combinar") is None


def test_extract_ctx_handles_trailing_js() -> None:
    html = _page("MLB3709682777", [], [])
    ctx = extract_ctx(html)
    assert ctx is not None and "appProps" in ctx


def test_parse_page_full_row_with_smart_reduction() -> None:
    smart = _row(
        "DESTAQUE JULHO",
        vig="1/jul a 1/ago",
        desc_rs="R$ 37,72",
        desc_pct="(63%)",
        final="R$ 22,14",
        recebe="R$\xa014,36",
        reduzimos="1,32",
        sugerido=False,
    )
    deal = _row("Julho de Ferias", chip=None)
    ativa = _row(
        "07.07 e Descontaco",
        badge="DESCONTAÇO",
        chip="ATIVA",
        action="Alterar",
        desc_rs="R$ 19,36",
        desc_pct="(32%)",
        final="R$ 40,50",
        sugerido=False,
    )
    html = _page("MLB3709682777", [smart, ativa], [deal])
    rows = parse_page(html, SELLER)
    assert {r.promo_name for r in rows} == {
        "DESTAQUE JULHO",
        "Julho de Ferias",
        "07.07 e Descontaco",
    }
    by = {r.promo_name: r for r in rows}

    d = by["DESTAQUE JULHO"]
    assert d.mlb_id == "MLB3709682777"
    assert d.final_price == Decimal("22.14")
    assert d.discount_value == Decimal("37.72")
    assert d.discount_pct == Decimal("63")
    assert d.meli_reduction == Decimal("1.32")  # banca SMART "Reduzimos R$ 1,32"
    assert d.you_receive == Decimal("14.36")
    assert d.sale_fee == Decimal("6.54")
    assert d.shipping_cost == Decimal("7.75")
    assert d.listing_type_label == "Clássico"

    f = by["Julho de Ferias"]
    assert f.final_price == Decimal("56.86")
    assert f.discount_pct == Decimal("5")
    assert f.is_suggested is True
    assert f.meli_reduction is None
    assert f.vigencia == "7 a 12/jul"

    a = by["07.07 e Descontaco"]
    assert a.status_chip == "ATIVA"
    assert a.badge == "DESCONTAÇO"
    assert a.action_label == "Alterar"
    assert a.final_price == Decimal("40.50")


def test_parse_page_skips_rows_without_mlb_link() -> None:
    # sem item_id no ancestral → linha não vinculável → descartada
    ctx = {"a": {"promotionList": {"promotionBoxes": [_row("X")], "collapsibleRows": []}}}
    html = '<script id="__NORDIC_RENDERING_CTX__">_n.ctx.r=' + json.dumps(ctx) + "</script>"
    assert parse_page(html, SELLER) == []


def test_parse_vigencia() -> None:
    from datetime import UTC, datetime

    from tiny_mirror.api.routers.ml_promotions import _parse_vigencia

    y = datetime.now(UTC).year
    s, e = _parse_vigencia("7 a 12/jul")
    assert (s.month, s.day, e.month, e.day, e.hour) == (7, 7, 7, 12, 23)
    s, e = _parse_vigencia("1/jul a 1/ago")
    assert (s.month, s.day, e.month, e.day) == (7, 1, 8, 1)
    s, e = _parse_vigencia("22/jun a 20/jul")
    assert (s.month, e.month) == (6, 7) and s.year == e.year == y
    # virada de ano: dez → jan rola o fim pro ano seguinte
    s, e = _parse_vigencia("20/dez a 5/jan")
    assert e.year == s.year + 1
    assert _parse_vigencia(None) == (None, None)
    assert _parse_vigencia("sem data") == (None, None)


def test_parse_row_extracts_promo_id_and_type_from_action() -> None:
    # coluna de ação com o urlCallback do painel (tipo + id juntos)
    row = _row("Julho de Ferias", chip=None, action="Participar")
    row["columns"][5] = {
        "lines": [
            {
                "button": {
                    "text": "Participar",
                    "urlCallback": "promotionType=tier&action=MODAL&scope=mlb&view_id=promos&promoId=P-MLB17791012",
                },
                "tracks": [{"data": {"event_data": {"promo_id": "P-MLB17791012"}}}],
            }
        ]
    }
    html = _page("MLB3709682777", [row], [])
    (p,) = parse_page(html, SELLER)
    assert p.promo_id == "P-MLB17791012"
    assert p.api_promo_type == "DEAL"  # tier -> DEAL
    assert p.action_label == "Participar"


def _line(content: str, *, kind: str | None = None, color: str = "black") -> dict:
    line: dict = {"primaryText": {"content": content, "color": color}}
    if kind:
        line["type"] = kind
    return line


def _row_5col(
    name_lines: list[dict],
    *,
    desc_rs: str,
    desc_pct: str,
    final: str,
    recebe: str,
    tarifa: str = "-R$\xa07,57",
    envio: str = "-R$\xa09,15",
    reduzimos: str | None = None,
    action: str = "Participar",
    callback: str | None = None,
) -> dict:
    """Linha no layout de 5 colunas do painel (estrutura real de 2026-11-30)."""
    charges: list[dict] = [
        {
            "type": "charges",
            "totalCharges": {
                "title": "Você recebe",
                "value": recebe,
                "detail": {
                    "title": "Detalhe de custos",
                    "costs": [
                        {"id": "price", "label": "Preço*", "value": final},
                        {
                            "id": "sale_fee",
                            "label": "Tarifa de venda**",
                            "value": tarifa,
                            "description": "Premium",
                        },
                        {
                            "id": "shipping",
                            "label": "Custo de envio do Mercado Livre e Full",
                            "value": envio,
                            "description": "Por conta do comprador",
                        },
                    ],
                    "summary": {"label": "Você recebe", "value": recebe},
                },
            },
        }
    ]
    if reduzimos:
        charges.append(
            {
                "type": "inline-text",
                "segments": [
                    {"content": "Reduzimos "},
                    {"content": f"R$ {reduzimos}"},
                    {"content": " das suas tarifas por cada venda"},
                ],
            }
        )
    button: dict = {"text": action}
    if callback:
        button["urlCallback"] = callback
    return {
        "isEmptyState": False,
        "isCoupon": False,
        "columns": [
            {"lines": name_lines},
            {
                "lines": [
                    {
                        "primaryText": {"content": desc_rs},
                        "secondaryText": {"content": desc_pct},
                    }
                ]
            },
            {"lines": [_line(final), _line("2 preços de atacado")]},
            {"lines": charges},
            {"lines": [{"type": "button", "button": button}]},
        ],
    }


def test_parse_5col_layout_lightning_reads_each_column_in_place() -> None:
    # MLB4406743011 em 2026-11-30: desconto R$ 268,01 (59%), preço final
    # R$ 188,99, você recebe R$ 99,63. O parser antigo gravava 188,99 como
    # desconto e 99,63 como preço final.
    row = _row_5col(
        [
            _line("Nova proposta!"),
            _line("Oferta relâmpago", kind="default"),
        ],
        desc_rs="R$ 268,01",
        desc_pct="(59%)",
        final="R$ 188,99",
        recebe="R$\xa099,63",
    )
    html = _page("MLB4406743011", [row], [])
    (p,) = parse_page(html, SELLER)
    assert p.promo_name == "Oferta relâmpago"
    assert p.badge == "Nova proposta!"
    assert p.is_suggested is True
    assert p.discount_value == Decimal("268.01")
    assert p.discount_pct == Decimal("59")
    assert p.final_price == Decimal("188.99")
    assert p.you_receive == Decimal("99.63")
    assert p.sale_fee == Decimal("7.57")
    assert p.shipping_cost == Decimal("9.15")
    assert p.action_label == "Participar"


def test_parse_5col_layout_name_vigencia_chip_and_smart_reduction() -> None:
    row = _row_5col(
        [
            _line("BLACK FRIDAY", kind="pill", color="white"),
            _line("Com redução de tarifas", kind="default"),
            _line("12 a 30/nov", color="gray"),
            _line("ATIVA", kind="pill"),
        ],
        desc_rs="R$ 46,22",
        desc_pct="(41%)",
        final="R$ 66,49",
        recebe="R$\xa049,77",
        reduzimos="3,40",
        action="Alterar",
        callback=(
            "promotionType=smart_campaign&action=MODAL&scope=mlb&view_id=promos"
            "&promoId=P-MLB18195022&offerId=OFFER-MLB3600558847-14473853245"
        ),
    )
    html = _page("MLB3600558847", [row], [])
    (p,) = parse_page(html, SELLER)
    assert p.promo_name == "Com redução de tarifas"
    assert p.badge == "BLACK FRIDAY"
    assert p.vigencia == "12 a 30/nov"
    assert p.status_chip == "ATIVA"
    assert p.final_price == Decimal("66.49")
    assert p.discount_value == Decimal("46.22")
    assert p.meli_reduction == Decimal("3.40")
    assert p.listing_type_label == "Premium"
    assert p.promo_id == "P-MLB18195022"
    assert p.api_promo_type == "SMART"


def test_parse_5col_layout_lightning_slot_vigencia() -> None:
    row = _row_5col(
        [
            _line("Oferta relâmpago", kind="default"),
            _line("Para OFFSHOP", color="gray"),
            _line("1/dez das 0 h às 12 h", color="gray"),
        ],
        desc_rs="R$ 6,96",
        desc_pct="(36%)",
        final="R$ 12,90",
        recebe="R$\xa05,77",
    )
    (p,) = parse_page(_page("MLB6143715282", [row], []), SELLER)
    assert p.vigencia == "1/dez das 0 h às 12 h"
    assert p.badge is None
    assert p.status_chip is None
    assert p.final_price == Decimal("12.90")


def test_parse_5col_layout_without_default_line_falls_back_to_first_text() -> None:
    row = _row_5col(
        [_line("Dezembro da OFFSHOP"), _line("1 a 31/dez", color="gray")],
        desc_rs="R$ 184,10",
        desc_pct="(41%)",
        final="R$ 272,90",
        recebe="R$\xa0165,11",
    )
    (p,) = parse_page(_page("MLB4406743011", [row], []), SELLER)
    assert p.promo_name == "Dezembro da OFFSHOP"
    assert p.final_price == Decimal("272.90")


def test_parse_page_reads_embedded_suggested_proposal() -> None:
    # MLB4406743011 em 2026-11-30: a linha "Novembro da OFFSHOP" (ATIVA) traz
    # embutida a SMART P-MLB18267030 com selo BLACK FRIDAY e banca R$ 12,87.
    active = _row_5col(
        [
            _line("Novembro da OFFSHOP", kind="default"),
            _line("1 a 30/nov", color="gray"),
            _line("ATIVA", kind="pill"),
        ],
        desc_rs="R$ 184,10",
        desc_pct="(40%)",
        final="R$ 272,90",
        recebe="R$\xa0165,11",
        action="Alterar",
    )
    active["suggestedDiscount"] = _row_5col(
        [
            _line("Nova proposta para ganhar competitividade!"),
            _line("BLACK FRIDAY", kind="pill", color="white"),
            _line("13 a 30/nov", color="gray"),
        ],
        desc_rs="R$ 268,01",
        desc_pct="(59%)",
        final="R$ 188,99",
        recebe="R$\xa0112,50",
        reduzimos="12,87",
        action="Melhorar",
        callback=(
            "promotionType=smart_campaign&action=MODAL&promoId=P-MLB18267030"
            "&offerId=CANDIDATE-MLB4406743011-77830405401&subType=ON_DEMAND"
        ),
    )
    active_row, proposal = parse_page(_page("MLB4406743011", [active], []), SELLER)
    assert active_row.promo_name == "Novembro da OFFSHOP"
    assert active_row.status_chip == "ATIVA"
    assert proposal.is_suggested is True
    assert proposal.promo_id == "P-MLB18267030"
    assert proposal.api_promo_type == "SMART"
    assert proposal.final_price == Decimal("188.99")
    assert proposal.meli_reduction == Decimal("12.87")
    assert proposal.status_chip is None
