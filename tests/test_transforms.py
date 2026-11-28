from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from samples import frames, match
from sparkdata import BRONZE_COLUMNS, bronze_rows, envelope, envelopes_from_frames
from streaming import transforms as T
from streaming.config import Config, parse_thresholds


def bronze(spark, values, **kw):
    return spark.createDataFrame(bronze_rows(values, **kw), BRONZE_COLUMNS)


def checked(spark, values):
    return T.with_quality(T.parse_trades(bronze(spark, values)))


def test_to_bronze_keeps_kafka_record(spark):
    kafka = spark.createDataFrame(
        [(b"BTC-USD", b'{"x":1}', "crypto-trades", 1, 42,
          datetime(2026, 11, 27, 14, tzinfo=UTC), 0)],
        ["key", "value", "topic", "partition", "offset", "timestamp", "timestampType"])
    row = T.to_bronze(kafka).first()
    assert (row.key, row.value, row.offset) == ("BTC-USD", '{"x":1}', 42)


def test_producer_output_parses_into_typed_silver(spark):
    trades, _ = envelopes_from_frames(frames())
    silver = T.to_silver(checked(spark, trades))
    rows = silver.collect()
    assert len(rows) == 33
    first_btc = next(r for r in rows if r.trade_id == 101)
    assert first_btc.price == Decimal("90000.0000000000")
    assert first_btc.notional_usd == Decimal("4500.0000000000")
    assert first_btc.maker_side == "buy" and first_btc.taker_side == "sell"
    assert first_btc.ingest_latency_ms == 500  # received 0.5 s after the trade
    assert first_btc.trade_time.microsecond == 0


@pytest.mark.parametrize("value, reason", [
    ("{not json", "malformed_json"),
    (envelope(match(1, "1", "1"), schema_version=2), "unsupported_schema_version"),
    (envelope({k: v for k, v in match(1, "1", "1").items() if k != "price"}),
     "missing_required_field"),
    (envelope(match(1, "abc", "1")), "invalid_number"),
    (envelope(match(1, "0", "1")), "non_positive_price_or_size"),
    (envelope(match(1, "1", "-2")), "non_positive_price_or_size"),
    (envelope(match(1, "1", "1", side="long")), "invalid_side"),
    (envelope({**match(1, "1", "1"), "time": "yesterday"}), "invalid_timestamp"),
    (envelope(match(1, "1", "1", seconds=3600)), "future_timestamp"),
])
def test_quality_rules(spark, value, reason):
    row = checked(spark, [value]).first()
    assert row.dq_reason == reason
    q = T.to_quarantine(checked(spark, [value])).first()
    assert q.dq_reason == reason and q.raw_value  # raw kept for replay


def test_valid_rows_have_no_reason(spark):
    assert checked(spark, [envelope(match(1, "1.5", "2"))]).first().dq_reason is None


def test_candle_math_matches_hand_calculation(spark):
    trades = [
        envelope(match(1, "100", "1", side="sell", seconds=0)),   # taker buy
        envelope(match(2, "110", "2", side="buy", seconds=10)),   # taker sell
        envelope(match(3, "90", "1", side="sell", seconds=20)),   # taker buy
        envelope(match(4, "95", "1", side="buy", seconds=20)),    # same time: id breaks tie
        envelope(match(5, "500", "1", side="buy", seconds=65)),   # next minute
    ]
    silver = T.to_silver(checked(spark, trades))
    c = {(r.window_start.minute): r for r in T.candles(silver).collect()}
    first = c[0]
    assert (first.open, first.high, first.low, first.close) == (
        Decimal("100"), Decimal("110"), Decimal("90"), Decimal("95"))
    assert first.volume == Decimal("5") and first.trade_count == 4
    assert first.quote_volume_usd == Decimal("505")
    assert first.vwap == Decimal("101")             # 505 / 5
    assert first.buy_volume == Decimal("2") and first.sell_volume == Decimal("3")
    assert first.max_trade_usd == Decimal("220")
    assert (first.window_end - first.window_start).total_seconds() == 60
    assert c[1].open == c[1].close == Decimal("500") and c[1].trade_count == 1


def test_large_trades_use_per_product_thresholds(spark):
    trades = [
        envelope(match(1, "90000", "1.2", product="BTC-USD")),   # $108k  >= 100k
        envelope(match(2, "90000", "1.0", product="BTC-USD")),   # $90k   <  100k
        envelope(match(3, "3000", "20", product="ETH-USD")),     # $60k   >= 50k
        envelope(match(4, "200", "100", product="SOL-USD")),     # $20k   <  25k
    ]
    silver = T.to_silver(checked(spark, trades))
    cfg = Config()
    alerts = T.large_trades(silver, cfg.large_trade_usd, cfg.large_trade_default_usd)
    assert sorted(r.trade_id for r in alerts.collect()) == [1, 3]


def test_parse_thresholds():
    assert parse_thresholds("BTC-USD:100000, ETH-USD:5e4") == {"BTC-USD": 1e5, "ETH-USD": 5e4}


def test_dlq_parsing(spark):
    _, dlq = envelopes_from_frames(frames())
    rows = T.parse_dlq(bronze(spark, dlq, topic="crypto-trades-dlq")).collect()
    assert sorted(r.error_type for r in rows) == ["invalid_json", "schema", "schema"]
