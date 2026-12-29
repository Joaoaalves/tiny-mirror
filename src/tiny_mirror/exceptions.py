"""Project-wide exception hierarchy.

All exceptions raised by tiny-mirror inherit from :class:`TinyMirrorException`
so that callers (FastAPI error handlers, queue consumers) can distinguish
project errors from unexpected ones with a single ``except`` clause.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any


class TinyMirrorException(Exception):
    """Base class for every exception raised by tiny-mirror."""

    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details

    def __str__(self) -> str:
        return self.message

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(message={self.message!r}, details={self.details!r})"


class TinyAPIException(TinyMirrorException):
    """Raised on errors when talking to the Tiny REST API."""

    def __init__(
        self,
        message: str,
        details: dict[str, Any] | None = None,
        status_code: int | None = None,
        response_body: str | None = None,
    ) -> None:
        super().__init__(message, details)
        self.status_code = status_code
        self.response_body = response_body


class RateLimitException(TinyAPIException):
    """Raised when the rate limit is exceeded after exhausting retries."""

    def __init__(
        self,
        message: str,
        details: dict[str, Any] | None = None,
        status_code: int | None = None,
        response_body: str | None = None,
        retry_after_seconds: int | None = None,
    ) -> None:
        super().__init__(message, details, status_code, response_body)
        self.retry_after_seconds = retry_after_seconds


class TokenExpiredException(TinyAPIException):
    """Raised when both access and refresh tokens are expired/invalid."""


class TinyNotFoundException(TinyAPIException):
    """Raised when the Tiny API returns 404 for a known resource."""

    def __init__(
        self,
        message: str,
        resource_type: str,
        resource_id: int | str,
        details: dict[str, Any] | None = None,
        status_code: int | None = 404,
        response_body: str | None = None,
    ) -> None:
        super().__init__(message, details, status_code, response_body)
        self.resource_type = resource_type
        self.resource_id = resource_id


class SyncException(TinyMirrorException):
    """Raised on errors during data synchronization operations."""

    def __init__(
        self,
        message: str,
        sync_type: str,
        details: dict[str, Any] | None = None,
        sync_log_id: int | None = None,
    ) -> None:
        super().__init__(message, details)
        self.sync_type = sync_type
        self.sync_log_id = sync_log_id


class QueueException(TinyMirrorException):
    """Raised on errors publishing or consuming RabbitMQ messages."""

    def __init__(
        self,
        message: str,
        details: dict[str, Any] | None = None,
        queue_name: str | None = None,
        routing_key: str | None = None,
    ) -> None:
        super().__init__(message, details)
        self.queue_name = queue_name
        self.routing_key = routing_key


class DatabaseException(TinyMirrorException):
    """Raised on unexpected database errors (constraint violation, lost connection, etc.)."""


class ConfigurationException(TinyMirrorException):
    """Raised on critical configuration errors detected at startup.

    Raising this from the lifespan startup must terminate the service with a
    non-zero exit code.
    """


class MLPromotionsReadError(TinyMirrorException):
    """Mercado Livre did not answer which promotions a listing has. Never the same
    as "no promotions": callers must keep what they already know."""

    def __init__(self, mlb_id: str, *, status_code: int | None, reason: str) -> None:
        super().__init__(
            f"O Mercado Livre não respondeu as promoções de {mlb_id}. Tente de novo em instantes.",
            {"mlb_id": mlb_id, "status_code": status_code, "reason": reason[:300]},
        )
        self.mlb_id = mlb_id
        self.status_code = status_code


class PromoMarginError(TinyMirrorException):
    """The promotion falls below the margin the user configured, or its margin cannot
    be calculated. Nothing was sent to Mercado Livre."""

    def __init__(
        self,
        mlb_id: str,
        *,
        minimum_pct: Decimal,
        margin_pct: Decimal | None,
        price: Decimal | None,
        is_burn_off: bool,
    ) -> None:
        rule = f"{'mínimo de queima' if is_burn_off else 'mínimo'} de {_pct(minimum_pct)}"
        if margin_pct is None:
            message = (
                f"Não deu para calcular a margem de {mlb_id}: falta custo, tarifa ou preço. "
                f"O {rule} não pôde ser conferido."
            )
        else:
            message = (
                f"A R$ {f'{price:.2f}'.replace('.', ',')}, a margem de {mlb_id} fica em "
                f"{_pct(margin_pct)}, abaixo do {rule}."
            )
        super().__init__(
            message,
            {
                "mlb_id": mlb_id,
                "margin_pct": None if margin_pct is None else float(margin_pct),
                "min_margin_pct": float(minimum_pct),
                "price": None if price is None else float(price),
                "is_burn_off": is_burn_off,
            },
        )


def _pct(value: Decimal) -> str:
    return f"{value:.2f}".rstrip("0").rstrip(".").replace(".", ",") + "%"
