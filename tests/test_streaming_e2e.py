"""Every downstream streaming query, end to end, with checkpoints and state.

Kafka is replaced by pre-written bronze files (bronze is a column mapping,
covered in test_transforms). With TEST_WITH_DELTA=1 the same test runs on
real Delta Lake, including the MERGE upsert used for candles.
"""

from __future__ import annotations

from dataclasses import replace

import pytest
from deltalake import DeltaTable

from samples import frames, match
from sparkdata import BRONZE_COLUMNS, bronze_rows, envelope, envelopes_from_frames
from streaming import transforms as T
from streaming.config import Config
from streaming.metrics import DeltaMetricsWriter, MetricsListener
from streaming.pipeline import (
    BRONZE_TRADES,
    GOLD_CANDLES,
    GOLD_LARGE,
    QUARANTINE,
    SILVER_TRADES,
    Pipeline,
)
from streaming.tools import collect_results, to_markdown


def write_bronze(spark, p, values, offset, seconds):
    df = spark.createDataFrame(bronze_rows(values, offset, seconds), BRONZE_COLUMNS)
    df.coalesce(1).write.mode("append").format(p.cfg.lake_format) \
        .partitionBy("ingest_date").save(p.path(BRONZE_TRADES))


def run(query):
    query.awaitTermination(300)
    assert query.exception() is None, query.exception()


@pytest.fixture()
def pipeline(spark, tmp_path, lake_format):
    cfg = replace(Config(), lake_root=str(tmp_path / "lake"),
                  checkpoint_root=str(tmp_path / "chk"), lake_format=lake_format,
                  available_now=True, max_files_per_trigger=1)
    writer = DeltaMetricsWriter(str(tmp_path / "lake" / "_ops" / "pipeline_metrics"),
                                flush_every_s=0)
    listener = MetricsListener(writer)
    spark.streams.addListener(listener)
    yield Pipeline(spark, cfg)
    spark.streams.removeListener(listener)


def test_pipeline_end_to_end(spark, pipeline, tmp_path):
    p = pipeline
    trades, _ = envelopes_from_frames(frames())
    bad = ["{not json", envelope(match(9, "0", "1"))]
    # Batch 1: a normal session (incl. last_match duplicate) plus two bad records.
    write_bronze(spark, p, trades + bad, 0, 0)
    # Batch 2: the same trades again (REST backfill overlap) + one new minute of trades.
    later = [envelope(match(200 + i, "91000", "0.2", seconds=300 + i), 300.5 + i)
             for i in range(5)]
    write_bronze(spark, p, trades[:10] + later, 100, 300)
    # Batch 3: a trade from 10 minutes earlier -> older than the 30 s watermark.
    late = envelope(match(99, "89000", "0.1", seconds=-300), 330)
    write_bronze(spark, p, [late], 200, 330)

    # Bronze -> silver reads one bronze file per batch (to exercise the watermark);
    # gold reads whole silver commits, as in production.
    gold = Pipeline(spark, replace(p.cfg, max_files_per_trigger=0))
    for start in (p.start_silver, p.start_quarantine, gold.start_candles,
                  gold.start_large_trades):
        run(start())

    silver = p.read_table(SILVER_TRADES)
    keys = [(r.product_id, r.trade_id) for r in silver.collect()]
    assert len(keys) == len(set(keys)), "duplicates reached silver"
    assert len(keys) == 33 + 5           # 33 unique + 5 new, late one dropped
    assert ("BTC-USD", 99) not in keys

    reasons = sorted(r.dq_reason for r in p.read_table(QUARANTINE).collect())
    assert reasons == ["malformed_json", "non_positive_price_or_size"]

    # Streaming candles (update mode + upsert) == batch candles over the same silver data.
    streamed = {(r.product_id, r.window_start): r for r in p.read_table(GOLD_CANDLES).collect()}
    expected = {(r.product_id, r.window_start): r for r in T.candles(silver).collect()}
    assert streamed.keys() == expected.keys()
    for key, exp in expected.items():
        got = streamed[key]
        assert (got.open, got.high, got.low, got.close, got.volume, got.vwap,
                got.trade_count) == (exp.open, exp.high, exp.low, exp.close, exp.volume,
                                     exp.vwap, exp.trade_count), key
        assert got.processed_at is not None

    alerts = p.read_table(GOLD_LARGE).collect()
    assert [(a.product_id, a.trade_id) for a in alerts] == [("ETH-USD", 501)]

    # Health metrics were written with delta-rs and record the late drop.
    metrics = DeltaTable(str(tmp_path / "lake" / "_ops" / "pipeline_metrics")).to_pandas()
    silver_m = metrics[metrics.query_name == "silver_trades"]
    assert silver_m.rows_dropped_by_watermark.sum() >= 1
    assert set(metrics.query_name) >= {"silver_trades", "gold_candles_1m"}

    # Restart with the same checkpoints: nothing is written twice.
    before = {t: p.read_table(t).count() for t in (SILVER_TRADES, QUARANTINE, GOLD_LARGE,
                                                    GOLD_CANDLES)}
    for start in (p.start_silver, p.start_quarantine, gold.start_candles,
                  gold.start_large_trades):
        run(start())
    assert {t: p.read_table(t).count() for t in before} == before

    results = collect_results(p)
    assert results["silver_trades"] == 38 and results["quarantined"] == 2
    assert results["duplicates_removed"] == 10           # backfill overlap re-sent 10 trades
    assert results["unique_valid_not_in_silver"] == 1    # the late trade, dropped by watermark
    assert "| silver trades | 38 |" in to_markdown(results)
