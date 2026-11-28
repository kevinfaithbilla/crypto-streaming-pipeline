"""Pure DataFrame transformations: bronze -> silver -> gold.

They work on batch and streaming DataFrames alike, so the exact code that
runs in the streaming queries is unit-tested on small batch DataFrames.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

SCHEMA_VERSION = 1
CORRUPT_COL = "_corrupt_record"
MONEY = DecimalType(28, 10)  # exact prices/sizes: no floating-point drift in sums

TRADE_SCHEMA = StructType([
    StructField("type", StringType()),
    StructField("trade_id", LongType()),
    StructField("sequence", LongType()),
    StructField("maker_order_id", StringType()),
    StructField("taker_order_id", StringType()),
    StructField("time", StringType()),
    StructField("product_id", StringType()),
    StructField("size", StringType()),   # Coinbase sends numbers as strings
    StructField("price", StringType()),
    StructField("side", StringType()),
])

ENVELOPE_SCHEMA = StructType([
    StructField("schema_version", IntegerType()),
    StructField("source", StringType()),
    StructField("received_at", StringType()),
    StructField("trade", TRADE_SCHEMA),
    StructField(CORRUPT_COL, StringType()),
])

DLQ_SCHEMA = StructType([
    StructField("schema_version", IntegerType()),
    StructField("source", StringType()),
    StructField("received_at", StringType()),
    StructField("error", StringType()),
    StructField("raw", StringType()),
])

QUALITY_REASONS = [
    "malformed_json", "unsupported_schema_version", "missing_required_field",
    "invalid_number", "non_positive_price_or_size", "invalid_side", "invalid_timestamp",
    "future_timestamp",
]

_JSON_OPTS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT_COL}


# --------------------------------------------------------------------------- bronze
def to_bronze(kafka_df: DataFrame) -> DataFrame:
    """The Kafka record exactly as received, plus Kafka metadata."""
    return kafka_df.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
        F.to_date("timestamp").alias("ingest_date"),
    )


def parse_dlq(bronze_dlq: DataFrame) -> DataFrame:
    d = F.from_json("value", DLQ_SCHEMA)
    return bronze_dlq.select(
        d["error"].alias("error"),
        F.split(d["error"], ":").getItem(0).alias("error_type"),
        d["source"].alias("source"),
        F.to_timestamp(d["received_at"]).alias("received_at"),
        d["raw"].alias("raw"),
        "kafka_timestamp", "ingest_date",
    )


# --------------------------------------------------------------------------- silver
def parse_trades(bronze_df: DataFrame) -> DataFrame:
    """Parse the envelope and type every field. Failed casts become NULL and are
    caught by the quality rules below (never silently dropped)."""
    env = F.from_json("value", ENVELOPE_SCHEMA, _JSON_OPTS)
    p = bronze_df.select("value", "partition", "offset", "kafka_timestamp",
                         env.alias("e"))
    t = F.col("e.trade")
    return p.select(
        "value", "partition", "offset", "kafka_timestamp",
        F.col(f"e.{CORRUPT_COL}").alias(CORRUPT_COL),
        F.col("e.schema_version").alias("schema_version"),
        F.col("e.source").alias("source"),
        F.to_timestamp("e.received_at").alias("received_at"),
        t["type"].alias("message_type"),
        t["trade_id"].alias("trade_id"),
        t["sequence"].alias("sequence"),
        t["product_id"].alias("product_id"),
        t["price"].alias("price_raw"),
        t["size"].alias("size_raw"),
        t["time"].alias("time_raw"),
        t["price"].cast(MONEY).alias("price"),
        t["size"].cast(MONEY).alias("size"),
        F.lower(t["side"]).alias("side"),
        F.to_timestamp(t["time"]).alias("trade_time"),
        t["maker_order_id"].alias("maker_order_id"),
        t["taker_order_id"].alias("taker_order_id"),
    )


def quality_reason(future_tolerance_s: int = 300) -> Column:
    """First failed rule for a parsed row, or NULL when the row is valid."""
    required = ["trade_id", "product_id", "price_raw", "size_raw", "time_raw", "side"]
    missing = None
    for c in required:
        missing = F.col(c).isNull() if missing is None else missing | F.col(c).isNull()
    return (
        F.when(F.col(CORRUPT_COL).isNotNull(), F.lit("malformed_json"))
        .when(F.col("schema_version").isNull()
              | (F.col("schema_version") != SCHEMA_VERSION), F.lit("unsupported_schema_version"))
        .when(missing, F.lit("missing_required_field"))
        .when(F.col("price").isNull() | F.col("size").isNull(), F.lit("invalid_number"))
        .when((F.col("price") <= 0) | (F.col("size") <= 0), F.lit("non_positive_price_or_size"))
        .when(~F.col("side").isin("buy", "sell"), F.lit("invalid_side"))
        .when(F.col("trade_time").isNull(), F.lit("invalid_timestamp"))
        .when(F.col("received_at").isNotNull()
              & (F.col("trade_time") > F.col("received_at")
                 + F.expr(f"INTERVAL {int(future_tolerance_s)} SECONDS")),
              F.lit("future_timestamp"))
    )


def with_quality(parsed: DataFrame) -> DataFrame:
    return parsed.withColumn("dq_reason", quality_reason())


def to_silver(checked: DataFrame) -> DataFrame:
    """Valid trades, typed, with the aggressor side and latency derived."""
    notional = (F.col("price") * F.col("size")).cast(MONEY)
    latency_ms = (F.col("received_at").cast("double") - F.col("trade_time").cast("double")) * 1000
    return checked.where(F.col("dq_reason").isNull()).select(
        "trade_id", "product_id", "price", "size",
        notional.alias("notional_usd"),
        F.col("side").alias("maker_side"),
        # Coinbase `side` is the maker's side; the taker (aggressor) is the opposite.
        F.when(F.col("side") == "sell", "buy").otherwise("sell").alias("taker_side"),
        "trade_time", "sequence", "source", "received_at",
        F.round(latency_ms).cast("long").alias("ingest_latency_ms"),
        "maker_order_id", "taker_order_id",
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.to_date("trade_time").alias("trade_date"),
    )


def to_quarantine(checked: DataFrame) -> DataFrame:
    return checked.where(F.col("dq_reason").isNotNull()).select(
        F.col("value").alias("raw_value"), "dq_reason", "product_id", "trade_id",
        "partition", "offset", "kafka_timestamp",
        F.current_timestamp().alias("quarantined_at"),
        F.to_date("kafka_timestamp").alias("ingest_date"),
    )


# --------------------------------------------------------------------------- gold
def candles(silver: DataFrame, window: str = "1 minute") -> DataFrame:
    """OHLCV candles per product and event-time window.

    open/close are the first/last trade by (trade_time, trade_id), so ties within
    the same microsecond are broken deterministically by the exchange's trade id.
    """
    order = F.struct("trade_time", "trade_id")
    taker_buy = F.col("taker_side") == "buy"
    agg = silver.groupBy(F.window("trade_time", window).alias("w"), "product_id").agg(
        F.min_by("price", order).alias("open"),
        F.max("price").alias("high"),
        F.min("price").alias("low"),
        F.max_by("price", order).alias("close"),
        F.sum("size").alias("volume"),
        F.sum("notional_usd").alias("quote_volume_usd"),
        F.count(F.lit(1)).alias("trade_count"),
        F.sum(F.when(taker_buy, F.col("size")).otherwise(F.lit(0))).alias("buy_volume"),
        F.sum(F.when(~taker_buy, F.col("size")).otherwise(F.lit(0))).alias("sell_volume"),
        F.max("notional_usd").alias("max_trade_usd"),
        F.max("trade_time").alias("last_trade_time"),
        F.round(F.avg("ingest_latency_ms"), 1).alias("avg_ingest_latency_ms"),
    )
    return agg.select(
        "product_id",
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "open", "high", "low", "close",
        F.col("volume").cast(MONEY).alias("volume"),
        F.col("quote_volume_usd").cast(DecimalType(28, 4)).alias("quote_volume_usd"),
        (F.col("quote_volume_usd") / F.col("volume")).cast(MONEY).alias("vwap"),
        "trade_count",
        F.col("buy_volume").cast(MONEY).alias("buy_volume"),
        F.col("sell_volume").cast(MONEY).alias("sell_volume"),
        F.col("max_trade_usd").cast(DecimalType(28, 4)).alias("max_trade_usd"),
        "last_trade_time", "avg_ingest_latency_ms",
        F.to_date("w.start").alias("window_date"),
    )


def threshold_column(thresholds: dict[str, float], default_usd: float) -> Column:
    expr = F.lit(float(default_usd))
    for product, usd in sorted(thresholds.items()):
        expr = F.when(F.col("product_id") == product, F.lit(float(usd))).otherwise(expr)
    return expr


def large_trades(silver: DataFrame, thresholds: dict[str, float],
                 default_usd: float) -> DataFrame:
    """Alert rows for trades whose USD value is at or above the product threshold."""
    return (
        silver.withColumn("threshold_usd", threshold_column(thresholds, default_usd))
        .where(F.col("notional_usd") >= F.col("threshold_usd"))
        .select("trade_id", "product_id", "trade_time", "price", "size", "notional_usd",
                "taker_side", "threshold_usd",
                F.current_timestamp().alias("detected_at"),
                "received_at", "trade_date")
    )
