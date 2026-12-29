"""Turns a request such as "every shelf at 25% off in this campaign" into one change per
listing, with the price and what is left of each sale. Reads only."""

from __future__ import annotations

import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Any

from tiny_mirror.services.ml_promotion_service import CO_PARTICIPATION_TYPES, PRICE_EDITABLE_TYPES
from tiny_mirror.services.promo_board_service import BoardRow
from tiny_mirror.services.promo_listing_service import (
    INDIVIDUAL_DISCOUNT,
    ActivePromo,
    Offer,
    Priced,
)
from tiny_mirror.services.promo_margin_service import Limits

OWN_CAMPAIGN = "SELLER_CAMPAIGN"
_CENT = Decimal("0.01")
# ML only takes a promotion that is at least 5% below the full price.
_MIN_DISCOUNT = Decimal(5)


class PlanAction(StrEnum):
    ENTER = "enter"
    REPRICE = "reprice"
    LEAVE = "leave"
    LIMITS = "limits"


@dataclass(frozen=True)
class Selection:
    """Which listings. Every filter given has to match."""

    is_all: bool = False
    mlb_ids: frozenset[str] = frozenset()
    skus: frozenset[str] = frozenset()
    search: str | None = None
    in_promo_id: str | None = None
    except_skus: frozenset[str] = frozenset()
    except_mlb_ids: frozenset[str] = frozenset()

    @property
    def is_empty(self) -> bool:
        return not (self.is_all or self.mlb_ids or self.skus or self.search or self.in_promo_id)

    def matches(self, row: BoardRow) -> bool:
        listing = row.listing
        sku = (listing.sku or "").upper()
        if listing.mlb_id in self.except_mlb_ids or sku in self.except_skus:
            return False
        if (self.mlb_ids or self.skus) and not (listing.mlb_id in self.mlb_ids or sku in self.skus):
            return False
        if self.search:
            text = _plain(f"{listing.title} {listing.sku} {listing.mlb_id}")
            if not all(word in text for word in _plain(self.search).split()):
                return False
        return self.in_promo_id is None or self.in_promo_id in _joined(row)


@dataclass(frozen=True)
class Step:
    action: PlanAction
    selection: Selection
    promo_type: str | None = None
    promo_id: str | None = None
    is_new_campaign: bool = False
    price: Decimal | None = None
    discount_pct: Decimal | None = None
    limits: Limits | None = None


@dataclass(frozen=True)
class Change:
    action: PlanAction
    row: BoardRow
    promo_type: str | None = None
    promo_id: str | None = None
    promo_name: str | None = None
    result: Priced | None = None
    limits: Limits | None = None
    # Price of the promotion being changed, when it is not the one that sets the price.
    promo_price: Decimal | None = None

    @property
    def price_before(self) -> Decimal:
        return self.promo_price or self.row.listing.current.price

    @property
    def key(self) -> tuple[str, str, str | None, str | None]:
        return self.row.listing.mlb_id, self.action, self.promo_type, self.promo_id


@dataclass(frozen=True)
class LeftOut:
    row: BoardRow
    reason: str


class LeftOutError(Exception):
    """The listing cannot take this change. The message is shown to the user."""


def build_changes(
    rows: list[BoardRow], steps: Iterable[Step]
) -> tuple[list[Change], list[LeftOut]]:
    changes: dict[tuple[str, str, str | None, str | None], Change] = {}
    left_out: list[LeftOut] = []
    for step in steps:
        for row in rows:
            if not step.selection.matches(row):
                continue
            try:
                change = _change(row, step)
            except LeftOutError as reason:
                left_out.append(LeftOut(row, str(reason)))
            else:
                changes[change.key] = change
    return list(changes.values()), left_out


def unknown_ids(rows: list[BoardRow], steps: Iterable[Step]) -> list[str]:
    """SKUs and listings asked for by name that are not among the active ones."""
    known = {r.listing.mlb_id for r in rows} | {(r.listing.sku or "").upper() for r in rows}
    asked = {name for step in steps for name in (*step.selection.mlb_ids, *step.selection.skus)}
    return sorted(asked - known)


def _change(row: BoardRow, step: Step) -> Change:
    match step.action:
        case PlanAction.ENTER:
            return _enter(row, step)
        case PlanAction.REPRICE:
            return _reprice(row, step)
        case PlanAction.LEAVE:
            return _leave(row, step)
        case PlanAction.LIMITS:
            return Change(PlanAction.LIMITS, row, limits=step.limits)


def _enter(row: BoardRow, step: Step) -> Change:
    listing = row.listing
    if step.is_new_campaign:
        result = _checked(row, listing.fees.at(_asked_price(row, step)))
        return Change(PlanAction.ENTER, row, OWN_CAMPAIGN, result=result)
    if step.promo_type == INDIVIDUAL_DISCOUNT:
        if any(promo.promo_type == INDIVIDUAL_DISCOUNT for promo in listing.active):
            raise LeftOutError("Já tem desconto individual")
        result = _checked(row, listing.fees.at(_asked_price(row, step)))
        return Change(PlanAction.ENTER, row, INDIVIDUAL_DISCOUNT, result=result)
    if step.promo_type in CO_PARTICIPATION_TYPES and not step.promo_id:
        offer = _best_paid_by_ml(row)
    else:
        if step.promo_id in _joined(row):
            raise LeftOutError("Já está nesta promoção")
        offer = next((o for o in row.offers if o.promo_id == step.promo_id), None)
    if offer is None:
        raise LeftOutError("O Mercado Livre não ofereceu esta promoção")
    if offer.promo_type in CO_PARTICIPATION_TYPES:
        price = offer.price
    elif offer.promo_type not in PRICE_EDITABLE_TYPES:
        raise LeftOutError("Só dá para entrar pelo Mercado Livre")
    elif offer.promo_type == OWN_CAMPAIGN or step.price or step.discount_pct is not None:
        price = _asked_price(row, step)
    else:
        price = offer.price
    result = _checked(row, listing.fees.at(price, offer.rebate))
    return Change(
        PlanAction.ENTER, row, offer.promo_type, offer.promo_id, offer.name, result=result
    )


def _best_paid_by_ml(row: BoardRow) -> Offer | None:
    """ML splits "reduced fees" in dozens of campaigns; to the user it is one promotion."""
    paid = [o for o in row.offers if o.promo_type in CO_PARTICIPATION_TYPES]
    return max(paid, key=lambda o: row.listing.fees.at(o.price, o.rebate).value, default=None)


def _reprice(row: BoardRow, step: Step) -> Change:
    promo = _running(row, step)
    if promo.promo_type not in PRICE_EDITABLE_TYPES:
        raise LeftOutError("Quem define este preço é o Mercado Livre")
    price = _asked_price(row, step)
    if price == promo.price:
        raise LeftOutError("Já está neste preço")
    result = _checked(row, row.listing.fees.at(price, promo.rebate))
    return Change(
        PlanAction.REPRICE,
        row,
        promo.promo_type,
        promo.promo_id,
        promo.name,
        result=result,
        promo_price=promo.price,
    )


def _leave(row: BoardRow, step: Step) -> Change:
    promo = _running(row, step)
    if promo.promo_type not in CO_PARTICIPATION_TYPES | PRICE_EDITABLE_TYPES:
        raise LeftOutError("Só dá para sair pelo Mercado Livre")
    others = [p for p in row.listing.by_price if p is not promo]
    fees = row.listing.fees
    after = (
        fees.at(others[0].price, others[0].rebate) if others else fees.at(row.listing.full_price)
    )
    return Change(PlanAction.LEAVE, row, promo.promo_type, promo.promo_id, promo.name, result=after)


def _running(row: BoardRow, step: Step) -> ActivePromo | Offer:
    """The promotion the user named or, when they did not, the one that sets the price."""
    running: list[ActivePromo | Offer] = [*row.listing.by_price, *row.scheduled]
    if step.promo_id:
        running = [p for p in running if p.promo_id == step.promo_id]
    elif step.promo_type:
        running = [p for p in running if p.promo_type == step.promo_type]
    if not running:
        raise LeftOutError("Não está nesta promoção" if step.promo_id else "Sem promoção ativa")
    return running[0]


def _joined(row: BoardRow) -> set[str | None]:
    return {p.promo_id for p in row.listing.active} | {p.promo_id for p in row.scheduled}


def _asked_price(row: BoardRow, step: Step) -> Decimal:
    if step.price:
        return step.price
    discount = step.discount_pct
    if discount is None and row.limits is not None:
        discount = row.limits.discount_pct
    if discount is None:
        raise LeftOutError("Falta dizer o desconto")
    return (row.listing.full_price * (100 - discount) / 100).quantize(_CENT)


def _checked(row: BoardRow, result: Priced) -> Priced:
    if result.price > row.listing.full_price * (100 - _MIN_DISCOUNT) / 100:
        raise LeftOutError("Desconto menor que 5%")
    if row.limits is not None and result.pct < row.limits.min_margin_pct:
        raise LeftOutError("Sobra abaixo do mínimo")
    return result


def _plain(value: str) -> str:
    decomposed = unicodedata.normalize("NFD", value.casefold())
    return "".join(c for c in decomposed if not unicodedata.combining(c))


def serialize_left_out(left_out: list[LeftOut]) -> list[dict[str, Any]]:
    return [
        {
            "mlb_id": x.row.listing.mlb_id,
            "sku": x.row.listing.sku,
            "title": x.row.listing.title,
            "reason": x.reason,
        }
        for x in left_out
    ]
