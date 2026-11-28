"""Route websocket frames: valid trades -> trades topic, bad frames -> DLQ.

Pure logic (no network) so it is fully unit-tested. It also tracks trade_id
per product to detect gaps (missed trades) and duplicates, which drive the
REST backfill after a reconnect.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from .kafka_io import Sink
from .schema import Rejected, dlq_envelope, parse_message, trade_envelope, validate_trade

log = logging.getLogger(__name__)


@dataclass
class Stats:
    frames: int = 0
    trades: int = 0
    dlq: int = 0
    heartbeats: int = 0
    gaps: int = 0           # number of gap events
    missing_trades: int = 0  # trade_ids skipped inside those gaps
    out_of_order: int = 0   # trade_id <= last seen (duplicates / replays)
    backfilled: int = 0
    reconnects: int = 0

    def as_dict(self) -> dict[str, int]:
        return dict(self.__dict__)


@dataclass
class TradeRouter:
    sink: Sink
    trades_topic: str
    dlq_topic: str
    products: set[str]
    clock: Callable[[], datetime] = field(default=lambda: datetime.now(UTC))
    stats: Stats = field(default_factory=Stats)
    last_trade_id: dict[str, int] = field(default_factory=dict)
    on_gap: Callable[[str, int, int], None] | None = None

    def handle_frame(self, raw: str | bytes, source: str = "ws") -> str:
        """Process one frame. Returns what happened: trade, dlq, heartbeat, control, error."""
        self.stats.frames += 1
        received_at = self.clock()
        try:
            msg = parse_message(raw)
        except Rejected as rej:
            self._dead_letter(rej.reason, rej.raw, received_at, source)
            return "dlq"

        kind = msg.get("type")
        if kind in ("match", "last_match", "rest_trade"):
            return self.handle_trade(msg, received_at, source)
        if kind == "heartbeat":
            self.stats.heartbeats += 1
            self._check_heartbeat(msg)
            return "heartbeat"
        if kind == "error":
            log.error("coinbase error: %s", msg)
            return "error"
        if kind == "subscriptions":
            log.info("subscribed: %s", msg.get("channels"))
        return "control"

    def handle_trade(self, msg: dict[str, Any], received_at: datetime, source: str) -> str:
        try:
            trade = validate_trade(msg, self.products)
        except Rejected as rej:
            self._dead_letter(rej.reason, rej.raw, received_at, source)
            return "dlq"

        last = self.last_trade_id.get(trade.product_id)
        if last is not None:
            if trade.trade_id > last + 1 and msg.get("type") == "match":
                missing = trade.trade_id - last - 1
                self.stats.gaps += 1
                self.stats.missing_trades += missing
                log.warning("%s: gap of %d trades (%d -> %d)", trade.product_id, missing,
                            last, trade.trade_id)
                if self.on_gap:
                    self.on_gap(trade.product_id, last, trade.trade_id)
            elif trade.trade_id <= last:
                self.stats.out_of_order += 1
        if last is None or trade.trade_id > last:
            self.last_trade_id[trade.product_id] = trade.trade_id

        self.sink.send(self.trades_topic, trade.product_id,
                       trade_envelope(msg, received_at, source))
        self.stats.trades += 1
        if source == "rest_backfill":
            self.stats.backfilled += 1
        return "trade"

    def _check_heartbeat(self, msg: dict[str, Any]) -> None:
        """Heartbeats carry last_trade_id: if it is ahead of us, we missed trades."""
        product, hb_last = msg.get("product_id"), msg.get("last_trade_id")
        last = self.last_trade_id.get(product) if product else None
        if isinstance(hb_last, int) and last is not None and hb_last > last + 50:
            # Only large lags: a heartbeat can legitimately be ahead of in-flight matches.
            log.warning("%s: heartbeat last_trade_id %d is ahead of %d", product, hb_last, last)
            if self.on_gap:
                self.on_gap(product, last, hb_last + 1)

    def _dead_letter(self, reason: str, raw: str, received_at: datetime, source: str) -> None:
        self.stats.dlq += 1
        log.warning("DLQ: %s", reason)
        self.sink.send(self.dlq_topic, "dlq", dlq_envelope(reason, raw, received_at, source))
