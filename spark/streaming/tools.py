"""Lake utilities.

    python -m streaming.tools report     # measured results as a Markdown table (for README)
    python -m streaming.tools optimize   # compact small files + VACUUM (Delta only)
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime

from pyspark.sql import functions as F

from .config import Config
from .pipeline import (
    BRONZE_DLQ,
    BRONZE_TRADES,
    GOLD_CANDLES,
    GOLD_LARGE,
    QUARANTINE,
    SILVER_TRADES,
    Pipeline,
)
from .session import build_session
from .transforms import parse_dlq

METRICS = ("_ops", "pipeline_metrics")
TABLES = [BRONZE_TRADES, BRONZE_DLQ, SILVER_TRADES, QUARANTINE, GOLD_CANDLES, GOLD_LARGE]


def _count(p: Pipeline, table) -> int:
    return p.read_table(table).count() if p.table_exists(table) else 0


def collect_results(p: Pipeline) -> dict[str, object]:
    """Every number here is computed from the lake: nothing is estimated."""
    r: dict[str, object] = {name: _count(p, t) for name, t in [
        ("bronze_trades", BRONZE_TRADES), ("dlq_messages", BRONZE_DLQ),
        ("silver_trades", SILVER_TRADES), ("quarantined", QUARANTINE),
        ("candles", GOLD_CANDLES), ("large_trade_alerts", GOLD_LARGE)]}
    if not r["bronze_trades"]:
        return r

    bronze = p.read_table(BRONZE_TRADES)
    span = bronze.agg(F.min("kafka_timestamp").alias("a"), F.max("kafka_timestamp").alias("b"),
                      F.countDistinct("partition").alias("parts")).first()
    seconds = max((span["b"] - span["a"]).total_seconds(), 1.0)
    per_sec = bronze.groupBy(F.date_trunc("second", "kafka_timestamp").alias("s")).count()
    peak = per_sec.agg(F.max("count").alias("peak"),
                       F.percentile_approx("count", 0.5).alias("p50")).first()
    # Minutes in which data actually arrived (a laptop that sleeps has idle gaps).
    active_min = bronze.select(F.date_trunc("minute", "kafka_timestamp")).distinct().count()
    r.update(run_start=str(span["a"]), run_end=str(span["b"]),
             run_minutes=round(seconds / 60, 1),
             active_minutes=active_min,
             avg_events_per_sec=round(int(r["bronze_trades"]) / seconds, 2),
             avg_events_per_sec_active=round(int(r["bronze_trades"]) / (active_min * 60), 2),
             p50_events_per_active_sec=peak["p50"], peak_events_per_sec=peak["peak"])
    # True duplicates = valid bronze rows minus distinct (product_id, trade_id).
    # Rows that are unique but not (yet) in silver were either dropped as late or
    # were still in flight when the job stopped; report them separately.
    from .transforms import parse_trades, with_quality

    valid = with_quality(parse_trades(bronze)).where("dq_reason IS NULL")
    counts = valid.agg(F.count(F.lit(1)).alias("rows"),
                       F.countDistinct("product_id", "trade_id").alias("unique")).first()
    r["duplicates_removed"] = int(counts["rows"]) - int(counts["unique"])
    r["unique_valid_not_in_silver"] = max(int(counts["unique"]) - int(r["silver_trades"]), 0)

    if r["silver_trades"]:
        silver = p.read_table(SILVER_TRADES)
        lat = silver.agg(
            F.percentile_approx("ingest_latency_ms", 0.5).alias("p50"),
            F.percentile_approx("ingest_latency_ms", 0.95).alias("p95")).first()
        r["exchange_to_producer_latency_ms_p50"] = lat["p50"]
        r["exchange_to_producer_latency_ms_p95"] = lat["p95"]
        r["per_product"] = {
            row["product_id"]: {"trades": row["n"], "usd_volume": round(float(row["usd"]), 2)}
            for row in silver.groupBy("product_id").agg(
                F.count(F.lit(1)).alias("n"), F.sum("notional_usd").alias("usd")).collect()}
        r["backfilled_trades"] = silver.where("source = 'rest_backfill'").count()

    if r["candles"]:
        c = p.read_table(GOLD_CANDLES).withColumn(
            "lag_s", F.col("processed_at").cast("double")
            - F.col("last_trade_time").cast("double"))
        e2e = c.agg(F.percentile_approx("lag_s", 0.5).alias("p50"),
                    F.percentile_approx("lag_s", 0.95).alias("p95")).first()
        r["trade_to_gold_latency_s_p50"] = round(float(e2e["p50"]), 1)
        r["trade_to_gold_latency_s_p95"] = round(float(e2e["p95"]), 1)

    if r["quarantined"]:
        r["quarantine_by_reason"] = {row["dq_reason"]: row["count"] for row in
                                     p.read_table(QUARANTINE).groupBy("dq_reason").count()
                                     .collect()}
    if r["dlq_messages"]:
        r["dlq_by_error"] = {row["error_type"]: row["count"] for row in
                             parse_dlq(p.read_table(BRONZE_DLQ)).groupBy("error_type").count()
                             .collect()}

    if p.cfg.is_delta and p.table_exists(METRICS):
        m = p.read_table(METRICS).where("num_input_rows > 0")
        r["late_rows_dropped_by_watermark"] = (
            p.read_table(METRICS).where("query_name = 'silver_trades'")
            .agg(F.coalesce(F.sum("rows_dropped_by_watermark"), F.lit(0))).first()[0])
        r["max_consumer_lag_offsets"] = (
            p.read_table(METRICS).agg(F.max("kafka_max_offsets_behind")).first()[0])
        r["batch_duration_ms"] = {
            row["query_name"]: {"p50": row["p50"], "p95": row["p95"]}
            for row in m.groupBy("query_name").agg(
                F.percentile_approx("batch_duration_ms", 0.5).alias("p50"),
                F.percentile_approx("batch_duration_ms", 0.95).alias("p95")).collect()}
    return r


def to_markdown(r: dict[str, object]) -> str:
    lines = [f"Measured on {datetime.now():%Y-%m-%d} with `python -m streaming.tools report`.",
             "", "| Metric | Value |", "|---|---|"]
    for key, value in r.items():
        if isinstance(value, dict):
            value = "<br>".join(f"{k}: {v}" for k, v in sorted(value.items()))
        lines.append(f"| {key.replace('_', ' ')} | {value} |")
    return "\n".join(lines)


def optimize(p: Pipeline, retain_hours: int) -> None:
    if not p.cfg.is_delta:
        print("optimize applies to Delta tables only")
        return
    for table in TABLES:
        if p.table_exists(table):
            path = p.path(table)
            print(f"OPTIMIZE {path}")
            p.spark.sql(f"OPTIMIZE delta.`{path}`").select("metrics.numFilesRemoved",
                                                           "metrics.numFilesAdded").show()
            p.spark.sql(f"VACUUM delta.`{path}` RETAIN {retain_hours} HOURS")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["report", "optimize"])
    parser.add_argument("--retain-hours", type=int, default=168)
    args = parser.parse_args(argv)
    # A second, small driver next to the running pipeline.
    os.environ["SPARK_DRIVER_MEMORY"] = os.getenv("TOOLS_DRIVER_MEMORY", "512m")
    cfg = Config.from_env()
    spark = build_session(cfg, app_name=f"crypto-tools-{args.command}")
    p = Pipeline(spark, cfg)
    try:
        if args.command == "report":
            print(to_markdown(collect_results(p)))
        else:
            optimize(p, args.retain_hours)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
