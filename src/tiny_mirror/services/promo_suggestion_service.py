"""Which promotions are worth entering today, given the user's rules. Reads only."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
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
from tiny_mirror.services.promo_margin_service import BURN_OFF_STATUS, MarginRules

INDIVIDUAL_DISCOUNT = "PRICE_DISCOUNT"
# Flash deals reserve stock and cannot be left, so they are never suggested.
SUGGESTED_TYPES = CO_PARTICIPATION_TYPES | PRICE_EDITABLE_TYPES
# ML only takes a promotion that is at least 5% below the full price.
_MAX_PROMO_SHARE = Decimal("0.95")


class Reason(StrEnum):
    DISPUTE = "dispute"
    IDLE = "idle"
    BURN_OFF = "burn_off"
    BELOW_MINIMUM = "below_minimum"
    LOSS = "loss"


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
    min_price: Decimal | None = None
    max_price: Decimal | None = None
    starts_at: datetime | None = None
    ends_at: datetime | None = None

    def price_reaching(self, target: Decimal) -> Decimal | None:
        """The highest price of this offer that is not above ``target``."""
        if self.promo_type not in PRICE_EDITABLE_TYPES:
            return self.price if self.price <= target else None
        price = min(target, self.max_price) if self.max_price else target
        if self.min_price is None or price < self.min_price:
            return None
        return price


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
    price_to_win: Decimal | None
    fees: Fees
    active: tuple[ActivePromo, ...] = ()
    is_catalog: bool = False
    # Empty when the catalog was not read lately.
    catalog_status: str | None = None
    winner_price: Decimal | None = None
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


@dataclass(frozen=True)
class Suggestion:
    listing: Listing
    reason: Reason
    action: Action
    result: Priced | None = None
    promo: Offer | ActivePromo | None = None
    # How many offers met the goal; the chosen one is the best of them.
    options: int = 0
    wins_dispute: bool = False

    @property
    def needs_decision(self) -> bool:
        return self.reason in (Reason.BELOW_MINIMUM, Reason.LOSS)


@dataclass
class Suggestions:
    recommended: list[Suggestion] = field(default_factory=list)
    decisions: list[Suggestion] = field(default_factory=list)
    disputes_at_a_loss: int = 0
    dismissed: int = 0


def suggest_all(
    listings: Iterable[tuple[Listing, list[Offer]]],
    rules: MarginRules,
    *,
    now: datetime,
    dismissed: frozenset[tuple[str, str]] = frozenset(),
) -> Suggestions:
    out = Suggestions()
    for listing, offers in listings:
        suggestion, is_dispute_at_a_loss = _suggest(listing, offers, rules, now)
        out.disputes_at_a_loss += is_dispute_at_a_loss
        if suggestion is None:
            continue
        if (listing.mlb_id, suggestion.reason) in dismissed:
            out.dismissed += 1
        elif suggestion.needs_decision:
            out.decisions.append(suggestion)
        else:
            out.recommended.append(suggestion)
    out.recommended.sort(key=lambda s: s.listing.sold_30d, reverse=True)
    out.decisions.sort(key=lambda s: s.listing.sold_30d, reverse=True)
    return out


def _suggest(
    listing: Listing, offers: list[Offer], rules: MarginRules, now: datetime
) -> tuple[Suggestion | None, bool]:
    minimum = rules.minimum_for(BURN_OFF_STATUS if listing.is_burn_off else None)
    if minimum is None:
        return None, False
    current = listing.current
    if current.value < 0 and listing.sold_30d > 0:
        return _stop_the_loss(listing, minimum), False
    if listing.stock < rules.min_stock:
        return None, False

    open_offers = [
        o
        for o in offers
        if o.promo_type in SUGGESTED_TYPES and (o.starts_at is None or o.starts_at <= now)
    ]
    target = listing.price_to_win
    is_losing = rules.dispute_enabled and target is not None and current.price > target
    winning: list[tuple[Offer, Priced]] = []
    if is_losing and target is not None:
        for offer in open_offers:
            price = offer.price_reaching(target)
            if price is not None and price < current.price:
                winning.append((offer, listing.fees.at(price, offer.rebate)))
        accepted = [w for w in winning if w[1].pct >= minimum]
        if accepted:
            best = max(accepted, key=lambda w: w[1].value)
            return _enter(listing, Reason.DISPUTE, best, len(accepted), wins=True), False

    # A discount of our own is only suggested to win a dispute: there is no campaign
    # behind it to bring visits.
    campaigns = [
        (o, listing.fees.at(o.price, o.rebate))
        for o in open_offers
        if o.promo_type != INDIVIDUAL_DISCOUNT and o.price < current.price
    ]
    accepted = [c for c in campaigns if c[1].pct >= minimum]
    if accepted and listing.is_burn_off and rules.burn_off_enabled:
        best = min(accepted, key=lambda c: c[1].price)
        return _enter(listing, Reason.BURN_OFF, best, len(accepted)), False
    if accepted and rules.idle_enabled and _is_idle(listing, rules.idle_days, now.date()):
        best = max(accepted, key=lambda c: c[1].value)
        return _enter(listing, Reason.IDLE, best, len(accepted)), False

    if winning:
        best = max(winning, key=lambda w: w[1].value)
        if best[1].value > 0:
            return _enter(listing, Reason.BELOW_MINIMUM, best, len(winning), wins=True), False
        return None, True
    return None, False


def _enter(
    listing: Listing,
    reason: Reason,
    best: tuple[Offer, Priced],
    options: int,
    wins: bool = False,
) -> Suggestion:
    offer, result = best
    return Suggestion(
        listing, reason, Action.ENTER, result, promo=offer, options=options, wins_dispute=wins
    )


def _stop_the_loss(listing: Listing, minimum: Decimal) -> Suggestion:
    target = listing.fees.cheapest_with(minimum)
    raise_list_price = Suggestion(listing, Reason.LOSS, Action.RAISE_LIST_PRICE, target)
    if not listing.active:
        return raise_list_price
    cheapest, *others = listing.by_price
    can_raise = (
        target is not None
        and cheapest.promo_type in PRICE_EDITABLE_TYPES
        and target.price <= listing.full_price * _MAX_PROMO_SHARE
        and all(promo.price >= target.price for promo in others)
    )
    if can_raise:
        return Suggestion(listing, Reason.LOSS, Action.RAISE_PROMO, target, promo=cheapest)
    after = (
        listing.fees.at(others[0].price, others[0].rebate)
        if others
        else listing.fees.at(listing.full_price)
    )
    if after.value > 0:
        return Suggestion(listing, Reason.LOSS, Action.LEAVE, after, promo=cheapest)
    return raise_list_price


def _is_idle(listing: Listing, days: int, today: date) -> bool:
    return listing.last_sale is not None and listing.last_sale < today - timedelta(days=days)


def serialize(suggestion: Suggestion) -> dict[str, Any]:
    listing, promo = suggestion.listing, suggestion.promo
    return {
        **_serialize_listing(listing),
        "reason": suggestion.reason,
        "action": suggestion.action,
        "wins_dispute": suggestion.wins_dispute,
        "options": suggestion.options,
        "current": _serialize_priced(listing.current),
        "result": _serialize_priced(suggestion.result) if suggestion.result else None,
        "promo": _serialize_promo(promo) if promo else None,
    }


def serialize_active(listing: Listing) -> list[dict[str, Any]]:
    return [
        {
            **_serialize_listing(listing),
            "promo": _serialize_promo(promo),
            "ends_at": promo.ends_at,
            "full_price": listing.full_price,
            "result": _serialize_priced(listing.fees.at(promo.price, promo.rebate)),
            "sets_the_price": position == 0,
        }
        for position, promo in enumerate(listing.by_price)
    ]


def _serialize_promo(promo: Offer | ActivePromo) -> dict[str, str | None]:
    return {"type": promo.promo_type, "id": promo.promo_id, "name": promo.name}


def _serialize_listing(listing: Listing) -> dict[str, Any]:
    return {
        "mlb_id": listing.mlb_id,
        "sku": listing.sku,
        "title": listing.title,
        "thumbnail": listing.thumbnail,
        "permalink": listing.permalink,
        "stock": listing.stock,
        "sold_30d": listing.sold_30d,
        "last_sale": listing.last_sale,
        "is_burn_off": listing.is_burn_off,
        "price_to_win": listing.price_to_win,
        "is_catalog": listing.is_catalog,
        "catalog_status": listing.catalog_status,
        "winner_price": listing.winner_price,
        "visits_30d": listing.visits_30d,
    }


def _serialize_priced(priced: Priced) -> dict[str, Decimal]:
    b = priced.breakdown
    return {
        "price": priced.price,
        "rebate": priced.rebate,
        "cost": b.base_cost,
        "freight": b.freight_value,
        "commission": b.commission_value,
        "tax": b.difal_value,
        "tax_pct": b.difal_pct,
        "ads": b.ads_value,
        "margin": priced.value,
        "margin_pct": priced.pct,
    }
