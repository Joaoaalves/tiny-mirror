"""Espelho AS-IS das promoções do Mercado Livre.

FATO, não decisão: pega o que o ``GET /seller-promotions/items/{MLB}`` retorna e
grava cru em ``ml_promotions`` — sem cap, sem piso, sem preço inventado. O motor
de decisão (cap/piso/margem) é outro sistema (``ml_promo_decisions``) e não passa
por aqui.

Mantém o espelho = estado ATUAL do ML: a cada sync de um anúncio, faz upsert das
promos retornadas e APAGA as que o ML não retorna mais (campanha encerrada).
Se o ML não responde (``MLPromotionsReadError``), as linhas ficam como estão.
As que nós inscrevemos não são apagadas: viram ``finished`` depois do fim, porque a
migração de campanha usa o preço delas como origem.
Alimentado por: webhook do ML (tempo real, por MLB), reconcile diário, e as
nossas próprias ações de escrita.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

import structlog
from sqlalchemy import and_, case, delete, func, not_, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from tiny_mirror.infrastructure.orm.models import MLListingORM, MLPromotionORM
from tiny_mirror.services.ml_promotion_service import MLPromotionService, _parse_iso_dt, _to_dec

logger = structlog.get_logger(__name__)

FINISHED = "finished"
# ML gives the individual discount no id, so its type is the mirror key.
INDIVIDUAL_DISCOUNT = "PRICE_DISCOUNT"
_ENROLLED_STATUSES = ("started", "pending")
# ML takes minutes to show an enrollment. Past this, what it answers wins over our mark.
_ENROLLMENT_LAG = timedelta(days=2)


def promo_to_row(mlb_id: str, sku: str | None, p: dict[str, Any]) -> dict[str, Any]:
    """Mapeia uma promo crua do ML para uma linha de ``ml_promotions``. Puro
    (sem I/O) — testável. ``promo_key`` = promotion_id quando existe, senão o
    type (seller PRICE_DISCOUNT não tem id)."""
    promo_id = p.get("id")
    ptype = (p.get("type") or "?")[:40]
    key = (str(promo_id) if promo_id else ptype)[:80]
    return {
        "mlb_id": mlb_id,
        "sku": sku,
        "promo_key": key,
        "promotion_id": str(promo_id)[:40] if promo_id else None,
        "promotion_type": ptype,
        "sub_type": (str(p["sub_type"])[:40] if p.get("sub_type") else None),
        "status": (str(p.get("status") or "")[:20]),
        "price": _to_dec(p.get("price")),
        "original_price": _to_dec(p.get("original_price")),
        "suggested_price": _to_dec(p.get("suggested_discounted_price")),
        "min_price": _to_dec(p.get("min_discounted_price")),
        "max_price": _to_dec(p.get("max_discounted_price")),
        "seller_percentage": _to_dec(p.get("seller_percentage")),
        "meli_percentage": _to_dec(p.get("meli_percentage")),
        "offer_id": (
            str(p.get("offer_id") or p.get("ref_id"))[:80]
            if (p.get("offer_id") or p.get("ref_id"))
            else None
        ),
        "name": p.get("name"),
        "start_date": _parse_iso_dt(p.get("start_date")),
        "finish_date": _parse_iso_dt(p.get("finish_date")),
        "stock": p.get("stock") if isinstance(p.get("stock"), dict) else None,
        "raw": p,
    }


async def mark_individual_discount_started(
    session: AsyncSession,
    *,
    mlb_id: str,
    sku: str | None,
    price: Decimal,
    start_date: datetime | None = None,
    finish_date: datetime | None = None,
) -> None:
    """Show a discount ML just accepted without waiting for the next sync. Does not commit."""
    fresh = {
        "status": "started",
        "price": price,
        "enrolled_at": func.now(),
        "last_seen_at": func.now(),
        "updated_at": func.now(),
        **({"start_date": start_date} if start_date else {}),
        **({"finish_date": finish_date} if finish_date else {}),
    }
    list_price = select(MLListingORM.price).where(MLListingORM.mlb_id == mlb_id).scalar_subquery()
    await session.execute(
        pg_insert(MLPromotionORM)
        .values(
            mlb_id=mlb_id,
            sku=sku,
            promo_key=INDIVIDUAL_DISCOUNT,
            promotion_type=INDIVIDUAL_DISCOUNT,
            original_price=list_price,
            raw={"type": INDIVIDUAL_DISCOUNT},
            **fresh,
        )
        .on_conflict_do_update(index_elements=["mlb_id", "promo_key"], set_=fresh)
    )


async def mark_exited(session: AsyncSession, *, mlb_id: str, promo_key: str) -> None:
    """Take a promotion ML just removed out of the active list. Does not commit."""
    await session.execute(
        update(MLPromotionORM)
        .where(MLPromotionORM.mlb_id == mlb_id, MLPromotionORM.promo_key == promo_key)
        .values(status="candidate", enrolled_at=None, updated_at=func.now())
        .execution_options(synchronize_session=False)
    )


class PromotionMirrorService:
    def __init__(self, ml_service: MLPromotionService) -> None:
        self._ml = ml_service

    async def sync_mlb(self, session: AsyncSession, mlb_id: str, sku: str | None = None) -> int:
        """Sincroniza o espelho de UM anúncio: busca eligible no ML e reconcilia
        ``ml_promotions``. Retorna o nº de promos espelhadas (0 limpa o anúncio)."""
        promos = await self._ml.fetch_eligible_promos(mlb_id)
        n = await self._reconcile_mlb(session, mlb_id, sku, promos, {})
        await session.commit()
        return n

    async def sync_all(self, session: AsyncSession) -> dict[str, int]:
        """Reconcilia TODOS os anúncios ativos E pausados. Pausado conta porque a
        promoção pode continuar rodando no ML mesmo com o anúncio pausado, e a UI
        os mostra no filtro 'Pausados'. Reconcile diário de segurança."""
        rows = (
            await session.execute(
                text("SELECT mlb_id, sku FROM ml_listings WHERE status IN ('active', 'paused')")
            )
        ).all()
        stats = {"mlbs": 0, "promos": 0, "errors": 0, "finished": 0}
        # Cache de datas de campanha por promotion_id — campanhas são poucas e
        # compartilhadas por muitos anúncios, então busca cada uma UMA vez.
        date_cache: dict[str, tuple[Any, Any]] = {}
        for mlb_id, sku in rows:
            stats["mlbs"] += 1
            try:
                promos = await self._ml.fetch_eligible_promos(mlb_id)
                stats["promos"] += await self._reconcile_mlb(
                    session, mlb_id, sku, promos, date_cache
                )
            except Exception as exc:  # pragma: no cover — rede
                stats["errors"] += 1
                logger.debug("promotion_mirror_sync_failed", mlb_id=mlb_id, error=str(exc))
        stats["finished"] = await self.finish_ended(session)
        await session.commit()
        logger.info("promotion_mirror_sync_all_done", **stats)
        return stats

    async def finish_ended(self, session: AsyncSession) -> int:
        """Retire promotions whose end date passed, on every listing (closed ones are
        never read again). The one-day margin covers end dates ML sends without a
        timezone. NÃO commita."""
        result = await session.execute(
            update(MLPromotionORM)
            .where(
                MLPromotionORM.status != FINISHED,
                MLPromotionORM.finish_date < func.now() - timedelta(days=1),
            )
            .values(status=FINISHED, updated_at=func.now())
            .execution_options(synchronize_session=False)
        )
        return int(getattr(result, "rowcount", 0) or 0)

    async def _reconcile_mlb(
        self,
        session: AsyncSession,
        mlb_id: str,
        sku: str | None,
        promos: list[dict[str, Any]],
        date_cache: dict[str, tuple[Any, Any]],
    ) -> int:
        """Upsert das promos vistas + DELETE das ausentes (mirror = estado atual
        do ML). NÃO commita (o caller decide o escopo da transação)."""
        if sku is None:
            sku = (
                await session.execute(
                    text("SELECT sku FROM ml_listings WHERE mlb_id = :m"), {"m": mlb_id}
                )
            ).scalar_one_or_none()

        is_protected = and_(
            MLPromotionORM.enrolled_at > func.now() - _ENROLLMENT_LAG,
            MLPromotionORM.status != FINISHED,
        )
        seen: set[str] = set()
        for p in promos:
            row = promo_to_row(mlb_id, sku, p)
            # Co-participação (SMART/PRICE_MATCHING/MARKETPLACE_CAMPAIGN) não traz
            # datas no elegível — completa pela campanha (cacheado por promo_id).
            if row["promotion_id"] and row["start_date"] is None:
                pid = row["promotion_id"]
                if pid not in date_cache:
                    date_cache[pid] = await self._ml.fetch_promotion_dates(
                        pid, row["promotion_type"]
                    )
                row["start_date"], row["finish_date"] = date_cache[pid]
            seen.add(row["promo_key"])
            stmt = (
                pg_insert(MLPromotionORM)
                .values(**row, last_seen_at=func.now(), updated_at=func.now())
                .on_conflict_do_update(
                    index_elements=["mlb_id", "promo_key"],
                    set_={
                        **{k: row[k] for k in row if k not in ("mlb_id", "promo_key")},
                        # Inscrição NOSSA (enrolled_at setado) manda no status E no
                        # preço: o ML demora/flapa pra mostrar 'started' no eligible, e
                        # o eligible do DEAL vem com price=0 — então NÃO deixamos o
                        # AS-IS rebaixar p/ 'candidate' nem zerar o preço que a gente
                        # fixou no enroll/modify (era o "R$ 0,00" que ressurgia).
                        # Inscrição nossa (enrolled_at): resiste só ao DOWNGRADE p/
                        # 'candidate' (lag do eligible). Se o ML retorna started/pending
                        # (ambos = inscrito; pending = programado p/ campanha futura), usa
                        # o do ML — senão um 'started' travado escondia o 'pending'.
                        "status": (
                            row["status"]
                            if row["status"] in _ENROLLED_STATUSES
                            else case(
                                (is_protected, MLPromotionORM.status),
                                else_=row["status"],
                            )
                        ),
                        # Idem preço: o eligible do DEAL/pending logo após o enroll vem 0,
                        # então preserva o nosso SÓ nesse caso. Se o ML traz preço REAL
                        # (>0), usa ele — senão um 0 fixado por engano ficava preso pra
                        # sempre (era o "Julho mostrando R$ 0,00").
                        "price": (
                            row["price"]
                            if (row["price"] is not None and row["price"] != 0)
                            else case(
                                (is_protected, MLPromotionORM.price),
                                else_=row["price"],
                            )
                        ),
                        # Uma promo encerrada que volta (o desconto individual reusa a
                        # mesma chave) é uma oferta nova: a inscrição antiga não vale.
                        "enrolled_at": case(
                            (MLPromotionORM.status == FINISHED, None),
                            else_=MLPromotionORM.enrolled_at,
                        ),
                        # Data que o ML não informou agora não apaga a que já temos;
                        # sem ela a promoção nunca seria encerrada.
                        **{
                            field: (
                                getattr(MLPromotionORM, field)
                                if row["promotion_id"]
                                else case(
                                    (is_protected, getattr(MLPromotionORM, field)), else_=None
                                )
                            )
                            for field in ("start_date", "finish_date")
                            if row[field] is None
                        },
                        "last_seen_at": func.now(),
                        "updated_at": func.now(),
                    },
                )
            )
            await session.execute(stmt)

        # Apaga as promos que o ML não retorna mais para este anúncio. As que NÓS
        # inscrevemos só saem depois de sumirem por mais que o atraso normal do ML
        # (o eligible pisca), e as encerradas ficam para ``finish_ended``. raw={} são
        # campanhas só do painel, que a API nunca lista: quem as limpa é o scraper.
        is_ours_still_valid = and_(
            MLPromotionORM.enrolled_at.isnot(None),
            or_(
                MLPromotionORM.last_seen_at > func.now() - _ENROLLMENT_LAG,
                func.coalesce(MLPromotionORM.finish_date < func.now(), False),
                MLPromotionORM.raw == text("'{}'::jsonb"),
            ),
        )
        await session.execute(
            delete(MLPromotionORM)
            .where(
                MLPromotionORM.mlb_id == mlb_id,
                MLPromotionORM.promo_key.notin_(seen),
                not_(is_ours_still_valid),
            )
            .execution_options(synchronize_session=False)
        )
        return len(seen)
