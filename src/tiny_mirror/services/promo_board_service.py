"""Every listing with what it runs, what the user's rules would change and all it was offered.

Reads only. Two locks have to hold together: how deep the discount goes and what is left of
the sale. The discount protects the user when the cost behind the margin is wrong.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from enum import StrEnum
from typing import Any
from zoneinfo import ZoneInfo

from tiny_mirror.services.ml_promotion_service import PRICE_EDITABLE_TYPES
from tiny_mirror.services.promo_margin_service import Limits, MarginRules
from tiny_mirror.services.promo_suggestion_service import (
    INDIVIDUAL_DISCOUNT,
    SUGGESTED_TYPES,
    Action,
    ActivePromo,
    Listing,
    Offer,
    Priced,
)

# ML only takes a promotion that is at least 5% below the full price.
_MAX_PROMO_SHARE = Decimal("0.95")
_CENT = Decimal("0.01")
_BRT = ZoneInfo("America/Sao_Paulo")
_LOSING = ("competing", "losing")


class Kind(StrEnum):
    ENTER = "enter"
    FIX = "fix"


@dataclass(frozen=True)
class Proposal:
    action: Action
    result: Priced | None
    promo: Offer | ActivePromo | None = None

    @property
    def kind(self) -> Kind:
        return Kind.ENTER if self.action == Action.ENTER else Kind.FIX


@dataclass(frozen=True)
class BoardRow:
    listing: Listing
    offers: list[Offer]
    limits: Limits | None = None
    proposal: Proposal | None = None
    is_outside: bool = False
    # Already accepted by ML, waiting for the campaign to start.
    scheduled: tuple[Offer, ...] = ()


def discount_pct(price: Decimal, full_price: Decimal) -> int:
    """Whole points, as on screen: 30.3% off is within a 30% limit."""
    return int(((1 - price / full_price) * 100).quantize(Decimal(1), ROUND_HALF_UP))


def build_board(
    listings: Iterable[tuple[Listing, list[Offer]]],
    rules: MarginRules,
    *,
    now: datetime,
    own_limits: Mapping[str, Limits] | None = None,
    scheduled: Mapping[str, list[Offer]] | None = None,
    dismissed: frozenset[tuple[str, str]] = frozenset(),
) -> list[BoardRow]:
    rows = []
    for listing, offers in listings:
        limits = (own_limits or {}).get(listing.mlb_id) or rules.limits_for(
            is_burn_off=listing.is_burn_off
        )
        row = BoardRow(
            listing, offers, limits, scheduled=tuple((scheduled or {}).get(listing.mlb_id, ()))
        )
        if limits is not None:
            row = _judge(row, limits, rules, now, dismissed)
        rows.append(row)
    rows.sort(key=lambda r: r.listing.sold_30d, reverse=True)
    return rows


def counts(rows: list[BoardRow]) -> dict[str, int]:
    return {
        "to_approve": sum(r.proposal is not None and r.proposal.kind == Kind.ENTER for r in rows),
        "outside": sum(r.is_outside for r in rows),
        "listings": len(rows),
    }


def _judge(
    row: BoardRow,
    limits: Limits,
    rules: MarginRules,
    now: datetime,
    dismissed: frozenset[tuple[str, str]],
) -> BoardRow:
    listing = row.listing
    is_outside = _is_outside(listing, limits)
    proposal = _best_offer(listing, row.offers, limits, rules, now)
    if proposal and (listing.mlb_id, proposal.kind) in dismissed:
        proposal = None
    if is_outside and (listing.mlb_id, Kind.FIX) in dismissed:
        is_outside = False
    if proposal is None and is_outside:
        proposal = _fix(listing, limits)
    return replace(row, proposal=proposal, is_outside=is_outside)


def _value_at_the_limit(listing: Listing, limits: Limits) -> Decimal:
    price = listing.full_price * (100 - limits.discount_pct) / 100
    return listing.fees.at(price.quantize(_CENT)).value


def _is_outside(listing: Listing, limits: Limits) -> bool:
    current = listing.current
    if current.pct < limits.min_margin_pct:
        return True
    is_too_deep = discount_pct(current.price, listing.full_price) > limits.max_discount_pct
    return is_too_deep and current.value < _value_at_the_limit(listing, limits)


def _may_go_to_the_maximum(listing: Listing, rules: MarginRules, now: datetime) -> bool:
    since = now.date() - timedelta(days=rules.idle_days)
    is_idle = listing.last_sale is not None and listing.last_sale < since
    return (
        (rules.dispute_enabled and listing.catalog_status in _LOSING)
        or (rules.idle_enabled and is_idle)
        or (rules.burn_off_enabled and listing.is_burn_off)
    )


def _best_offer(
    listing: Listing, offers: list[Offer], limits: Limits, rules: MarginRules, now: datetime
) -> Proposal | None:
    """The lowest price the limits allow. A deeper discount is taken when Mercado Livre
    pays for it and it leaves at least as much as the usual one."""
    if listing.stock < rules.min_stock:
        return None
    deepest = (
        limits.max_discount_pct
        if _may_go_to_the_maximum(listing, rules, now)
        else limits.discount_pct
    )
    usual_value = _value_at_the_limit(listing, limits)
    allowed: list[tuple[Offer, Priced]] = []
    for offer in offers:
        if offer.promo_type not in SUGGESTED_TYPES or offer.promo_type == INDIVIDUAL_DISCOUNT:
            continue
        if offer.price >= listing.current.price:
            continue
        result = listing.fees.at(offer.price, offer.rebate)
        if result.pct < limits.min_margin_pct:
            continue
        is_within = discount_pct(offer.price, listing.full_price) <= deepest
        if is_within or (offer.rebate > 0 and result.value >= usual_value):
            allowed.append((offer, result))
    if not allowed:
        return None

    def preference(option: tuple[Offer, Priced]) -> tuple[bool, Decimal, Decimal]:
        offer, result = option
        return _starts_later(offer, now), result.price, -result.value

    offer, result = min(allowed, key=preference)
    return Proposal(Action.ENTER, result, offer)


def _starts_later(offer: Offer, now: datetime) -> bool:
    return offer.starts_at is not None and offer.starts_at > now


def _fix(listing: Listing, limits: Limits) -> Proposal:
    """Back inside the limits: raise our own promotion, leave the one ML prices, or, when
    neither is enough, change the price of the listing itself."""
    target = listing.fees.cheapest_with(limits.min_margin_pct)
    lowest = (listing.full_price * (100 - limits.max_discount_pct) / 100).quantize(_CENT)
    if target is not None and target.price < lowest:
        target = listing.fees.at(lowest)
    if not listing.active:
        return Proposal(Action.RAISE_LIST_PRICE, target)
    cheapest, *others = listing.by_price
    if (
        target is not None
        and cheapest.promo_type in PRICE_EDITABLE_TYPES
        and target.price <= listing.full_price * _MAX_PROMO_SHARE
        and all(promo.price >= target.price for promo in others)
    ):
        return Proposal(Action.RAISE_PROMO, target, cheapest)
    after = (
        listing.fees.at(others[0].price, others[0].rebate)
        if others
        else listing.fees.at(listing.full_price)
    )
    if after.pct >= limits.min_margin_pct:
        return Proposal(Action.LEAVE, after, cheapest)
    return Proposal(Action.RAISE_LIST_PRICE, target)


def serialize_row(row: BoardRow) -> dict[str, Any]:
    listing, proposal = row.listing, row.proposal
    chosen = proposal.promo if proposal and proposal.kind == Kind.ENTER else None
    return {
        "mlb_id": listing.mlb_id,
        "sku": listing.sku,
        "title": listing.title,
        "thumbnail": listing.thumbnail,
        "permalink": listing.permalink,
        "full_price": listing.full_price,
        "stock": listing.stock,
        "sold_30d": listing.sold_30d,
        "visits_30d": listing.visits_30d,
        "is_burn_off": listing.is_burn_off,
        "is_catalog": listing.is_catalog,
        "catalog_status": listing.catalog_status,
        "limits": asdict(row.limits) if row.limits else None,
        "is_outside": row.is_outside,
        "current": _serialize_line(listing, listing.current),
        "active": [_serialize_promo(listing, promo) for promo in listing.by_price],
        "scheduled": [_serialize_promo(listing, promo) for promo in row.scheduled],
        "proposal": proposal
        and {
            "action": proposal.action,
            "kind": proposal.kind,
            "line": _serialize_line(listing, proposal.result) if proposal.result else None,
            "promo": _identify(proposal.promo) if proposal.promo else None,
        },
        "offers": [
            _serialize_promo(listing, offer)
            for offer in sorted(row.offers, key=lambda o: o.price)
            if offer is not chosen and offer.promo_type != INDIVIDUAL_DISCOUNT
        ],
    }


def _identify(promo: Offer | ActivePromo) -> dict[str, Any]:
    return {
        "type": promo.promo_type,
        "id": promo.promo_id,
        "name": promo.name,
        "starts_at": _real_time(promo.promo_type, promo.starts_at),
        "ends_at": _real_time(promo.promo_type, promo.ends_at),
    }


def _real_time(promo_type: str, at: datetime | None) -> datetime | None:
    """ML sends the seller's own campaigns in Brasília time without saying so; the mirror
    keeps that clock time as UTC."""
    if at is None or promo_type != "SELLER_CAMPAIGN":
        return at
    return at.replace(tzinfo=_BRT)


def _serialize_promo(listing: Listing, promo: Offer | ActivePromo) -> dict[str, Any]:
    priced = listing.fees.at(promo.price, promo.rebate)
    return {"promo": _identify(promo), "line": _serialize_line(listing, priced)}


def _serialize_line(listing: Listing, priced: Priced) -> dict[str, Any]:
    b = priced.breakdown
    return {
        "discount_pct": discount_pct(priced.price, listing.full_price),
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


_ENTERS = frozenset(
    {
        "enroll_offer",
        "enroll_campaign_item",
        "activate_candidate",
        "create_price_discount",
        "direct_create_price_discount",
        "modify_promotion",
        "resubscribe_promotion",
        "reprice",
    }
)
_ENROLLED = ("started", "pending")
# ML answers "enrolled" minutes, sometimes an hour, before it shows the promotion.
_ML_LAG = timedelta(hours=2)


def confirmation(
    *,
    action: str,
    at: datetime,
    ml_status: str | None,
    seen_at: datetime | None,
    is_latest: bool,
    now: datetime,
) -> str | None:
    """What Mercado Livre itself showed after the change, not what it answered to it.
    ``None`` when there is nothing left to compare with."""
    is_exit = action == "exit_promotion"
    if not is_latest or not (is_exit or action in _ENTERS):
        return None
    if ml_status is None or seen_at is None or seen_at <= at:
        return "checking" if now - at < _ML_LAG else None
    if (ml_status in _ENROLLED) is not is_exit:
        return "confirmed"
    return "checking" if seen_at - at < _ML_LAG else "missing"
