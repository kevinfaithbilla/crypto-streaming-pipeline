"""Hand-made Coinbase-shaped messages for tests (synthetic, not market data)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

BASE_TIME = datetime(2026, 11, 27, 14, 0, 0, tzinfo=UTC)


def iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def match(trade_id: int, price: str, size: str, side: str = "buy",
          product: str = "BTC-USD", seconds: float = 0.0, sequence: int | None = None,
          kind: str = "match") -> dict:
    return {
        "type": kind, "trade_id": trade_id,
        "sequence": sequence if sequence is not None else 1_000_000 + trade_id,
        "maker_order_id": f"m-{trade_id}", "taker_order_id": f"t-{trade_id}",
        "time": iso(BASE_TIME + timedelta(seconds=seconds)),
        "product_id": product, "size": size, "price": price, "side": side,
    }


def heartbeat(product: str, last_trade_id: int, seconds: float = 0.0) -> dict:
    return {"type": "heartbeat", "sequence": 1, "last_trade_id": last_trade_id,
            "product_id": product, "time": iso(BASE_TIME + timedelta(seconds=seconds))}


SUBSCRIPTIONS = {"type": "subscriptions", "channels": [
    {"name": "matches", "product_ids": ["BTC-USD", "ETH-USD", "SOL-USD"]}]}


def frames() -> list[str]:
    """A short, realistic session: subscriptions, trades, heartbeats and junk."""
    msgs: list[dict | str] = [
        SUBSCRIPTIONS,
        match(100, "90000.00", "0.010", "sell", seconds=-1, kind="last_match"),
    ]
    tid = 100
    for s in range(0, 150, 5):  # 2.5 minutes of BTC trades
        tid += 1
        msgs.append(match(tid, f"{90000 + s:.2f}", "0.050", "sell" if s % 2 else "buy",
                          seconds=s))
    msgs += [match(500, "3000.00", "1.5", "buy", "ETH-USD", 10),
             match(501, "3001.00", "20.0", "sell", "ETH-USD", 20),  # $60k: large trade
             heartbeat("BTC-USD", tid, 150),
             "{broken json",
             match(502, "-1", "1", "buy", "ETH-USD", 30),             # negative price
             match(77, "150.0", "1", "buy", "DOGE-USD", 30)]           # not subscribed
    return [m if isinstance(m, str) else json.dumps(m) for m in msgs]
