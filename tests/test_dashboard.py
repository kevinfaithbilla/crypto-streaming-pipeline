"""Render the Streamlit dashboard against a small Delta lake built from pipeline output."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
from deltalake import write_deltalake
from streamlit.testing.v1 import AppTest

from samples import frames, match
from sparkdata import BRONZE_COLUMNS, bronze_rows, envelope, envelopes_from_frames
from streaming import transforms as T
from streaming.config import Config
from streaming.metrics import METRICS_SCHEMA

APP = str(Path(__file__).resolve().parents[1] / "dashboard" / "app.py")


def to_arrow(df) -> pa.Table:
    """Spark DataFrame -> Arrow with UTC microsecond timestamps (what Delta stores)."""
    table = pa.Table.from_pandas(df.toPandas(), preserve_index=False)
    cols = []
    for f in table.schema:
        col = table[f.name]
        if pa.types.is_timestamp(f.type):
            col = pc.assume_timezone(col.cast(pa.timestamp("us")), "America/New_York") \
                if f.type.tz is None else col.cast(pa.timestamp("us", tz="UTC"))
            col = col.cast(pa.timestamp("us", tz="UTC"))
        cols.append(col)
    return pa.Table.from_arrays(cols, names=table.column_names)


def build_lake(spark, root: Path) -> None:
    trades, dlq = envelopes_from_frames(frames())
    trades.append(envelope(match(900, "3000", "30", product="ETH-USD", seconds=40)))
    bronze = spark.createDataFrame(bronze_rows(trades), BRONZE_COLUMNS)
    silver = T.to_silver(T.with_quality(T.parse_trades(bronze)))
    cfg = Config()
    from pyspark.sql import functions as F

    candles = T.candles(silver).withColumn("processed_at", F.current_timestamp())
    write_deltalake(str(root / "gold/candles_1m"), to_arrow(candles))
    write_deltalake(str(root / "gold/large_trades"),
                    to_arrow(T.large_trades(silver, cfg.large_trade_usd,
                                            cfg.large_trade_default_usd)))
    dlq_df = spark.createDataFrame(bronze_rows(dlq, topic="crypto-trades-dlq"), BRONZE_COLUMNS)
    write_deltalake(str(root / "bronze/dlq"), to_arrow(dlq_df))
    rows = [{"recorded_at": r.trade_time, "query_name": q, "batch_id": i,
             "num_input_rows": 10, "input_rows_per_second": 2.5,
             "processed_rows_per_second": 20.0, "batch_duration_ms": 900,
             "rows_dropped_by_watermark": 1 if q == "silver_trades" else 0, "state_rows": 5,
             "kafka_max_offsets_behind": 3 if q == "bronze_trades" else None,
             "watermark": None}
            for i, r in enumerate(silver.select("trade_time").collect())
            for q in ("bronze_trades", "silver_trades")]
    for r in rows:
        r["recorded_at"] = r["recorded_at"].astimezone()
    write_deltalake(str(root / "_ops/pipeline_metrics"),
                    pa.Table.from_pylist(rows, schema=METRICS_SCHEMA))


def test_dashboard_renders(spark, tmp_path, monkeypatch):
    build_lake(spark, tmp_path)
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path))
    at = AppTest.from_file(APP, default_timeout=60).run()
    assert not at.exception, at.exception
    assert not at.warning, [w.value for w in at.warning]  # e.g. deprecation notices
    assert at.title[0].value == "Real-Time Crypto Market Data Pipeline"
    labels = {m.label: m.value for m in at.metric}
    assert labels["DLQ messages"] == "3"
    assert int(labels["Late trades dropped"]) == 34  # 1 per silver_trades metric row
    assert labels["BTC-USD"].startswith("$")
    assert labels["Consumer lag (offsets)"] == "3" or labels["Consumer lag (offsets)"] == "n/a"
    assert len(at.dataframe) == 1  # alerts table: ETH trades of $60k and $90k
    assert len(at.dataframe[0].value) == 2


def test_dashboard_waits_for_data(tmp_path, monkeypatch):
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "empty"))
    at = AppTest.from_file(APP, default_timeout=60).run()
    assert not at.exception
    assert "Waiting for the first gold candles" in at.info[0].value
