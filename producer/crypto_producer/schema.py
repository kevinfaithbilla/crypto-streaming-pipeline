"""The trade contract: what a valid Coinbase `match` message looks like.

Coinbase sends one `match` message per executed trade:

    {"type": "match", "trade_id": 10, "sequence": 50,
     "maker_order_id": "...", "taker_order_id": "...",
     "time": "2014-11-07T08:19:27.028459Z", "product_id": "BTC-USD",
     "size": "5.23512", "price": "400.23", "side": "sell"}

`side` is the MAKER's side, so the aggressor (taker) is the opposite:
side == "sell" means a buyer lifted the offer (taker buy).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

SCHEMA_VERSION = 1
TRADE_TYPES = {"match", "last_match"}


class Trade(BaseModel):
    """Validated view of a match. Unknown fields are allowed (Coinbase may add some)."""

    model_config = ConfigDict(extra="allow", frozen=True)

    type: Literal["match", "last_match", "rest_trade"]
    trade_id: int = Field(gt=0)
    product_id: str = Field(min_length=3)
    price: Decimal = Field(gt=0)
    size: Decimal = Field(gt=0)
    side: Literal["buy", "sell"]
    time: datetime
    sequence: int | None = Field(default=None, ge=0)

    @field_validator("time")
    @classmethod
    def _tz_aware(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("time must include a time zone")
        return v.astimezone(UTC)

    @property
    def taker_side(self) -> str:
        return "buy" if self.side == "sell" else "sell"


class Rejected(Exception):
    def __init__(self, reason: str, raw: str) -> None:
        super().__init__(reason)
        self.reason = reason
        self.raw = raw


def parse_message(raw: str | bytes) -> dict[str, Any]:
    """JSON-decode a websocket frame; anything that isn't a JSON object is rejected."""
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    try:
        msg = json.loads(text)
    except json.JSONDecodeError as exc:
        raise Rejected(f"invalid_json: {exc.msg}", text) from exc
    if not isinstance(msg, dict):
        raise Rejected("invalid_json: not an object", text)
    return msg


def validate_trade(msg: dict[str, Any], allowed_products: set[str] | None = None) -> Trade:
    """Return a Trade or raise Rejected with a short, countable reason."""
    raw = json.dumps(msg, separators=(",", ":"), default=str)
    try:
        trade = Trade.model_validate(msg)
    except ValidationError as exc:
        first = exc.errors()[0]
        field = ".".join(str(p) for p in first["loc"]) or "message"
        raise Rejected(f"schema: {field}: {first['type']}", raw) from exc
    if allowed_products and trade.product_id not in allowed_products:
        raise Rejected("schema: product_id: not_subscribed", raw)
    return trade


def trade_envelope(raw_trade: dict[str, Any], received_at: datetime, source: str) -> dict:
    """Kafka value for a valid trade: the original message, untouched, plus
    ingestion metadata. Bronze keeps exactly this."""
    return {
        "schema_version": SCHEMA_VERSION,
        "source": source,  # "ws" or "rest_backfill"
        "received_at": received_at.astimezone(UTC).isoformat(),
        "trade": raw_trade,
    }


def dlq_envelope(reason: str, raw: str, received_at: datetime, source: str) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "source": source,
        "received_at": received_at.astimezone(UTC).isoformat(),
        "error": reason,
        "raw": raw[:10_000],
    }
