"""What is left of a sale at a price, with the ads spend and the rebate of ML in it."""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

import pytest

from tiny_mirror.services.promo_listing_service import Fees

pytestmark = pytest.mark.unit

# At R$ 100: cost 50 + commission 10 + tax 11.50 + freight 5 = 23.5% margin.
FEES = Fees(Decimal(50), Decimal(10), [{"min": 0, "max": None, "cost": 5}])


def test_rebate_and_ads_change_what_is_left() -> None:
    assert FEES.at(Decimal(100)).value == Decimal("23.50")
    assert FEES.at(Decimal(100), Decimal(4)).value == Decimal("27.50")
    assert replace(FEES, ads_cost=Decimal("4.29")).at(Decimal(100)).value == Decimal("19.21")


def test_price_that_reaches_the_minimum_also_pays_for_the_ads() -> None:
    without_ads = FEES.cheapest_with(Decimal(10))
    with_ads = replace(FEES, ads_cost=Decimal(6)).cheapest_with(Decimal(10))
    assert without_ads is not None and with_ads is not None
    assert with_ads.price > without_ads.price
    assert Decimal(10) <= with_ads.pct < Decimal("10.1")


def test_no_price_reaches_an_impossible_margin() -> None:
    assert FEES.cheapest_with(Decimal(95)) is None
