"""A listing with its promotions, and what is left of the sale at any price."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

from tiny_mirror.services.ml_promotion_service import CO_PARTICIPATION_TYPES, PRICE_EDITABLE_TYPES
from tiny_mirror.services.pricing_service import (
    MarginBreakdown,
    PricingDataError,
    margin_at_price,
    target_price_for_min_margin_pct,
)

INDIVIDUAL_DISCOUNT = "PRICE_DISCOUNT"
# Flash deals reserve stock and cannot be left, so they are never suggested.
SUGGESTED_TYPES = CO_PARTICIPATION_TYPES | PRICE_EDITABLE_TYPES


class Action(StrEnum):
    ENTER = "enter"
    RAISE_PROMO = "raise_promo"
    LEAVE = "leave"
    RAISE_LIST_PRICE = "raise_list_price"


@dataclass(frozen=True)
class Offer:
    mlb_id: str
    promo_type: str
    promo_id: str | None
    name: str | None
    price: Decimal
    rebate: Decimal = Decimal(0)
    starts_at: datetime | None = None
    ends_at: datetime | None = None


@dataclass(frozen=True)
class ActivePromo:
    mlb_id: str
    promo_type: str
    promo_id: str | None
    name: str | None
    price: Decimal
    rebate: Decimal = Decimal(0)
    ends_at: datetime | None = None
    starts_at: datetime | None = None


@dataclass(frozen=True)
class Fees:
    base_cost: Decimal
    commission_pct: Any
    freight_bands: list[dict[str, Any]]
    commission_bands: list[dict[str, Any]] | None = None
    ads_cost: Decimal = Decimal(0)

    def at(self, price: Decimal, rebate: Decimal = Decimal(0)) -> Priced:
        breakdown = margin_at_price(
            price=price,
            base_cost=self.base_cost,
            commission_pct=self.commission_pct,
            freight_bands=self.freight_bands,
            commission_bands=self.commission_bands,
            ads_cost=self.ads_cost,
        )
        return Priced(breakdown, rebate)

    def cheapest_with(self, margin_pct: Decimal) -> Priced | None:
        try:
            price = target_price_for_min_margin_pct(
                base_cost=self.base_cost,
                commission_pct=self.commission_pct,
                freight_bands=self.freight_bands,
                commission_bands=self.commission_bands,
                min_margin_pct=margin_pct,
                ads_cost=self.ads_cost,
            )
        except PricingDataError:
            return None
        # Rounding to cents, or landing on the edge of a fee band, can miss by a cent.
        for cents in range(3):
            priced = self.at(price + Decimal(cents) / 100)
            if priced.pct >= margin_pct:
                return priced
        return None


@dataclass(frozen=True)
class Listing:
    mlb_id: str
    sku: str | None
    title: str | None
    thumbnail: str | None
    permalink: str | None
    full_price: Decimal
    stock: int
    sold_30d: int
    last_sale: date | None
    is_burn_off: bool
    fees: Fees
    active: tuple[ActivePromo, ...] = ()
    is_catalog: bool = False
    # Empty when the catalog was not read lately.
    catalog_status: str | None = None
    visits_30d: int | None = None

    @property
    def by_price(self) -> list[ActivePromo]:
        return sorted(self.active, key=lambda promo: promo.price)

    @property
    def current(self) -> Priced:
        if self.active:
            cheapest = self.by_price[0]
            return self.fees.at(cheapest.price, cheapest.rebate)
        return self.fees.at(self.full_price)


@dataclass(frozen=True)
class Priced:
    breakdown: MarginBreakdown
    rebate: Decimal

    @property
    def price(self) -> Decimal:
        return self.breakdown.price

    @property
    def value(self) -> Decimal:
        return self.breakdown.margin_value + self.rebate

    @property
    def pct(self) -> Decimal:
        return (self.value / self.price * 100).quantize(Decimal("0.01"))
