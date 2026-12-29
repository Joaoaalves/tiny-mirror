"""Which listings a plan touches, at what price, and why the others stay out."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from tests.unit.test_ml_promo_safe_writes import _service
from tiny_mirror.api.routers.ml_promo_plan_runner import CampaignError, _create_campaign, _reason
from tiny_mirror.api.routers.ml_promo_plans import CampaignIn, PlanIn, StepIn
from tiny_mirror.infrastructure.orm.models import MLPromoPlanORM
from tiny_mirror.services.promo_board_service import BoardRow
from tiny_mirror.services.promo_listing_service import ActivePromo, Fees, Listing, Offer
from tiny_mirror.services.promo_margin_service import Limits
from tiny_mirror.services.promo_plan_service import (
    PlanAction,
    Selection,
    Step,
    build_changes,
    unknown_ids,
)

pytestmark = pytest.mark.unit

FEES = Fees(Decimal(40), Decimal(10), [{"min": 0, "max": None, "cost": 5}])
LIMITS = Limits(Decimal(30), Decimal(35), Decimal(10))
EVERY = Selection(is_all=True)


def _row(
    mlb_id: str = "MLB1", *, offers: tuple[Offer, ...] = (), limits: Any = LIMITS, **changes: Any
) -> BoardRow:
    values: dict[str, Any] = {
        "sku": f"SKU-{mlb_id}",
        "title": "Suporte de Televisão",
        "thumbnail": None,
        "permalink": None,
        "full_price": Decimal(100),
        "stock": 10,
        "sold_30d": 1,
        "last_sale": None,
        "is_burn_off": False,
        "fees": FEES,
    }
    return BoardRow(Listing(mlb_id=mlb_id, **(values | changes)), list(offers), limits)


def _offer(kind: str, promo_id: str, price: int, rebate: int = 0) -> Offer:
    return Offer("MLB1", kind, promo_id, promo_id, Decimal(price), Decimal(rebate))


def _active(kind: str, promo_id: str | None, price: int) -> ActivePromo:
    return ActivePromo("MLB1", kind, promo_id, promo_id, Decimal(price))


def _enter(**changes: Any) -> Step:
    return Step(PlanAction.ENTER, EVERY, **changes)


def _reasons(rows: list[BoardRow], step: Step) -> list[str]:
    return [x.reason for x in build_changes(rows, [step])[1]]


def test_new_campaign_uses_the_usual_discount_of_each_listing() -> None:
    own = Limits(Decimal(20), Decimal(25), Decimal(10), is_own=True)
    changes, _ = build_changes(
        [_row("MLB1"), _row("MLB2", limits=own)], [_enter(is_new_campaign=True)]
    )
    assert [c.result and c.result.price for c in changes] == [Decimal("70.00"), Decimal("80.00")]
    assert {(c.promo_type, c.promo_id) for c in changes} == {("SELLER_CAMPAIGN", None)}


def test_nothing_goes_below_the_minimum_margin() -> None:
    assert _reasons([_row()], _enter(is_new_campaign=True, discount_pct=Decimal(45))) == [
        "Sobra abaixo do mínimo"
    ]


@pytest.mark.parametrize(
    ("row", "step", "reason"),
    [
        (_row(), _enter(promo_id="P"), "O Mercado Livre não ofereceu esta promoção"),
        (_row(active=(_active("DEAL", "P", 90),)), _enter(promo_id="P"), "Já está nesta promoção"),
        (
            _row(offers=(_offer("LIGHTNING", "P", 80),)),
            _enter(promo_id="P"),
            "Só dá para entrar pelo Mercado Livre",
        ),
        (_row(), _enter(is_new_campaign=True, price=Decimal(97)), "Desconto menor que 5%"),
        (_row(limits=None), _enter(is_new_campaign=True), "Falta dizer o desconto"),
        (_row(), Step(PlanAction.LEAVE, EVERY), "Sem promoção ativa"),
        (
            _row(active=(_active("SMART", "P", 90),)),
            Step(PlanAction.REPRICE, EVERY, price=Decimal(80)),
            "Quem define este preço é o Mercado Livre",
        ),
    ],
)
def test_says_why_a_listing_stays_out(row: BoardRow, step: Step, reason: str) -> None:
    assert _reasons([row], step) == [reason]


def test_mercado_livre_price_wins_where_it_decides() -> None:
    row = _row(offers=(_offer("SMART", "P", 85, 3),))
    [change], _ = build_changes([row], [_enter(promo_id="P", discount_pct=Decimal(20))])
    assert change.result and change.result.price == 85 and change.result.rebate == 3


def test_reduced_fees_take_the_campaign_that_leaves_the_most() -> None:
    row = _row(offers=(_offer("SMART", "LOW", 70, 1), _offer("PRICE_MATCHING", "HIGH", 85, 2)))
    [change], _ = build_changes([row], [_enter(promo_type="SMART")])
    assert change.promo_id == "HIGH"


def test_repricing_compares_with_the_promotion_itself() -> None:
    row = _row(active=(_active("SMART", "S", 75), _active("DEAL", "D", 90)))
    step = Step(PlanAction.REPRICE, EVERY, promo_id="D", price=Decimal(80))
    [change], _ = build_changes([row], [step])
    assert change.price_before == 90


def test_leaving_shows_what_is_left_after_it() -> None:
    row = _row(active=(_active("DEAL", "D", 70), _active("SMART", "S", 80)))
    [change], _ = build_changes([row], [Step(PlanAction.LEAVE, EVERY, promo_id="D")])
    assert change.result and change.result.price == 80


def test_selection_filters_add_up_and_ignore_accents() -> None:
    rows = [_row("MLB1"), _row("MLB2"), _row("MLB3", title="Caixa")]
    chosen = Selection(search="televisao suporte", except_skus=frozenset({"SKU-MLB2"}))
    changes, _ = build_changes(rows, [Step(PlanAction.ENTER, chosen, is_new_campaign=True)])
    assert [c.row.listing.mlb_id for c in changes] == ["MLB1"]


def test_names_what_was_not_found() -> None:
    step = Step(PlanAction.LEAVE, Selection(skus=frozenset({"SKU-MLB1", "NOPE"})))
    assert unknown_ids([_row()], [step]) == ["NOPE"]


def test_the_last_step_wins_for_the_same_listing() -> None:
    first = _enter(is_new_campaign=True)
    second = Step(
        PlanAction.ENTER,
        Selection(mlb_ids=frozenset({"MLB1"})),
        is_new_campaign=True,
        discount_pct=Decimal(10),
    )
    [change], _ = build_changes([_row()], [first, second])
    assert change.result and change.result.price == 90


@pytest.mark.parametrize(
    "step",
    [
        {"action": "enter", "listings": {"all": True}},
        {"action": "enter", "listings": {}, "new_campaign": True},
        {"action": "enter", "listings": {"all": True}, "new_campaign": True, "promo_id": "P"},
        {"action": "reprice", "listings": {"all": True}},
        {"action": "limits", "listings": {"all": True}},
        {"action": "reprice", "listings": {"all": True}, "price": "10", "discount_pct": "10"},
    ],
)
def test_refuses_a_step_that_does_not_say_enough(step: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        StepIn.model_validate(step)


def test_refuses_a_campaign_in_the_past_and_an_empty_plan() -> None:
    yesterday = date.today() - timedelta(days=2)
    with pytest.raises(ValidationError):
        CampaignIn(name="Queima", start_date=yesterday, end_date=date.today())
    with pytest.raises(ValidationError):
        PlanIn(requester="u", title="Vazio")


def _plan() -> MLPromoPlanORM:
    return MLPromoPlanORM(
        id="p",
        campaign_name="Queima",
        campaign_start=date(2027, 1, 5),
        campaign_end=date(2027, 1, 18),
        created_at=datetime.now(UTC),
    )


@pytest.mark.asyncio
async def test_creates_the_campaign_with_the_documented_body() -> None:
    service, writes = _service([], write=httpx.Response(201, json={"id": "C-MLB9"}))
    assert await _create_campaign(_plan(), service) == "C-MLB9"
    [sent] = writes
    assert sent.url.path == "/seller-promotions/promotions"
    assert httpx.Response(200, content=sent.content).json() == {
        "promotion_type": "SELLER_CAMPAIGN",
        "sub_type": "FLEXIBLE_PERCENTAGE",
        "name": "Queima",
        "start_date": "2027-01-05T00:00:00",
        "finish_date": "2027-01-18T23:59:59",
    }


@pytest.mark.asyncio
async def test_says_why_mercado_livre_refused_the_campaign() -> None:
    refusal = httpx.Response(400, json={"message": "Invalid dates", "error": "bad_request"})
    service, _ = _service([], write=refusal)
    with pytest.raises(CampaignError, match="Invalid dates"):
        await _create_campaign(_plan(), service)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("start", "is_ours"), [("2027-01-05T00:00:00", True), ("2026-12-01", False)]
)
async def test_never_creates_the_same_campaign_twice(
    monkeypatch: pytest.MonkeyPatch, start: str, is_ours: bool
) -> None:
    service, writes = _service([])

    async def existing() -> list[dict[str, Any]]:
        return [{"id": "C-1", "name": "Queima", "start_date": start}]

    monkeypatch.setattr(service, "list_seller_campaigns", existing)
    if is_ours:
        assert await _create_campaign(_plan(), service) == "C-1"
    else:
        with pytest.raises(CampaignError, match="Já existe"):
            await _create_campaign(_plan(), service)
    assert writes == []


def test_finds_the_sentence_inside_any_answer() -> None:
    assert _reason({"step": "x", "response": {"message": "Sem estoque"}}) == "Sem estoque"
    assert _reason("Anúncio pausado") == "Anúncio pausado"
    assert _reason(None) == "sem resposta"
