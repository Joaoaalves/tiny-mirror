"""Live round-trip of the 5-column panel layout into ``ml_panel_promos``.

The ML seller panel moved vigência/chip into the name column (2026-11-28).
Parsing that layout with the old 6-column indices stored the final price as
the discount and "você recebe" as the final price, so the promotions board
showed the wrong price. This parses a 5-column page, upserts it through the
service and reads the stored row back. Uses a fake MLB and cleans up.
"""

from __future__ import annotations

from decimal import Decimal

import httpx
import pytest
from sqlalchemy import text

from tests.unit.test_ml_panel_scrape import SELLER, _line, _page, _row_5col
from tiny_mirror.database import AsyncSessionLocal
from tiny_mirror.services.ml_panel_scrape_service import MLPanelScrapeService, parse_page

pytestmark = pytest.mark.e2e

FAKE_MLB = "MLB9999999901"


@pytest.mark.asyncio
async def test_5col_row_is_stored_with_final_price_in_place(live_db: None) -> None:
    row = _row_5col(
        [_line("Nova proposta!"), _line("Oferta relâmpago", kind="default")],
        desc_rs="R$ 268,01",
        desc_pct="(59%)",
        final="R$ 188,99",
        recebe="R$\xa099,63",
    )
    promos = parse_page(_page(FAKE_MLB, [row], []), SELLER)
    async with httpx.AsyncClient() as http:
        service = MLPanelScrapeService(http, "/dev/null", SELLER.removeprefix("MLB"))
        try:
            await service._upsert(promos)
            async with AsyncSessionLocal() as session:
                stored = (
                    await session.execute(
                        text(
                            "SELECT promo_name, discount_value, discount_pct, final_price, "
                            "you_receive FROM ml_panel_promos WHERE mlb_id = :m"
                        ),
                        {"m": FAKE_MLB},
                    )
                ).one()
        finally:
            async with AsyncSessionLocal() as session:
                await session.execute(
                    text("DELETE FROM ml_panel_promos WHERE mlb_id = :m"), {"m": FAKE_MLB}
                )
                await session.commit()
    assert stored.promo_name == "Oferta relâmpago"
    assert stored.discount_value == Decimal("268.01")
    assert stored.discount_pct == Decimal("59")
    assert stored.final_price == Decimal("188.99")
    assert stored.you_receive == Decimal("99.63")
