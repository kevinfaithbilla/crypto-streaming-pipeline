"""Build bronze rows the same way production does: producer envelopes -> Kafka record."""

from __future__ import annotations

import json
from datetime import timedelta

from crypto_producer.router import TradeRouter
from samples import BASE_TIME

BRONZE_COLUMNS = ["key", "value", "topic", "partition", "offset", "kafka_timestamp",
                  "ingested_at", "ingest_date"]


class ListSink:
    def __init__(self):
        self.messages = []

    def send(self, topic, key, value):
        self.messages.append((topic, key, value))

    def poll(self):
        pass

    def flush(self, timeout=30):
        return 0


def envelopes_from_frames(frames: list[str], clock_offset_s: float = 0.5):
    """Run frames through the real producer router; return (trades, dlq) envelopes."""
    sink = ListSink()
    router = TradeRouter(sink, "crypto-trades", "crypto-trades-dlq",
                         {"BTC-USD", "ETH-USD", "SOL-USD"},
                         clock=lambda: BASE_TIME + timedelta(seconds=clock_offset_s))
    for f in frames:
        router.handle_frame(f)
    trades = [m[2] for m in sink.messages if m[0] == "crypto-trades"]
    dlq = [m[2] for m in sink.messages if m[0] == "crypto-trades-dlq"]
    return trades, dlq


def bronze_rows(values: list, start_offset: int = 0, seconds: float = 0.0,
                topic: str = "crypto-trades") -> list[tuple]:
    ts = BASE_TIME + timedelta(seconds=seconds)
    rows = []
    for i, v in enumerate(values):
        value = v if isinstance(v, str) else json.dumps(v)
        rows.append(("k", value, topic, 0, start_offset + i, ts + timedelta(milliseconds=i),
                     ts, ts.date()))
    return rows


def envelope(trade: dict, received_offset_s: float = 0.5, **overrides) -> dict:
    received = BASE_TIME + timedelta(seconds=received_offset_s)
    env = {"schema_version": 1, "source": "ws", "received_at": received.isoformat(),
           "trade": trade}
    env.update(overrides)
    return env
