"""Streaming queries (medallion architecture).

    Kafka / Event Hubs
      |-- crypto-trades -----> bronze.trades (raw, append)
      |                          |-- silver.trades (typed, deduped by trade_id, watermark)
      |                          |     |-- gold.candles_1m   (OHLCV + VWAP, MERGE upsert)
      |                          |     '-- gold.large_trades (alerts, append)
      |                          '-- quarantine.trades (failed quality rules, append)
      '-- crypto-trades-dlq -> bronze.dlq (producer-side rejects, append)

Exactly-once: each query has its own checkpoint (Kafka offsets + state store).
Delta sinks commit one atomic version per micro-batch and record the batch id,
so a batch replayed after a crash is skipped. The candle upsert is a MERGE on
(product_id, window_start), which is idempotent: replaying it gives the same table.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import DataStreamWriter, StreamingQuery

from . import transforms as T
from .config import Config

log = logging.getLogger(__name__)

BRONZE_TRADES = ("bronze", "trades")
BRONZE_DLQ = ("bronze", "dlq")
SILVER_TRADES = ("silver", "trades")
QUARANTINE = ("quarantine", "trades")
GOLD_CANDLES = ("gold", "candles_1m")
GOLD_LARGE = ("gold", "large_trades")
CANDLE_KEYS = ["product_id", "window_start"]


class Pipeline:
    def __init__(self, spark: SparkSession, cfg: Config):
        self.spark = spark
        self.cfg = cfg

    # ------------------------------------------------------------------ helpers
    def path(self, table: tuple[str, str]) -> str:
        return self.cfg.path(*table)

    def table_exists(self, table: tuple[str, str]) -> bool:
        try:
            _ = self.spark.read.format(self.cfg.lake_format).load(self.path(table)).schema
            return True
        except AnalysisException:
            return False
        except Exception as exc:  # storage not reachable yet, etc.
            log.debug("table check %s: %s", table, exc)
            return False

    def wait_for_table(self, table: tuple[str, str], running: list[StreamingQuery],
                       timeout_s: int = 900) -> None:
        deadline = time.monotonic() + timeout_s
        while not self.table_exists(table):
            for q in running:
                if q.exception() is not None:
                    raise RuntimeError(f"query {q.name} failed: {q.exception()}")
            if time.monotonic() > deadline:
                raise TimeoutError(f"{'.'.join(table)} did not appear within {timeout_s}s; "
                                   "is the producer running?")
            log.info("waiting for %s ...", ".".join(table))
            time.sleep(5)

    def read_table(self, table: tuple[str, str]) -> DataFrame:
        return self.spark.read.format(self.cfg.lake_format).load(self.path(table))

    def read_stream(self, table: tuple[str, str]) -> DataFrame:
        reader = self.spark.readStream.format(self.cfg.lake_format)
        if not self.cfg.is_delta:  # file sources need an explicit schema
            reader = reader.schema(self.read_table(table).schema)
        if self.cfg.max_files_per_trigger:
            reader = reader.option("maxFilesPerTrigger", self.cfg.max_files_per_trigger)
        return reader.load(self.path(table))

    def kafka_stream(self, topic: str) -> DataFrame:
        return (self.spark.readStream.format("kafka")
                .options(**self.cfg.kafka_options())
                .option("subscribe", topic)
                .option("startingOffsets", self.cfg.starting_offsets)
                .option("maxOffsetsPerTrigger", self.cfg.max_offsets_per_trigger)
                # A recreated local broker restarts offsets at 0: don't crash on that.
                .option("failOnDataLoss", "false")
                .load())

    def _trigger(self, writer: DataStreamWriter) -> DataStreamWriter:
        if self.cfg.available_now:
            return writer.trigger(availableNow=True)
        return writer.trigger(processingTime=self.cfg.trigger_interval)

    def _start_sink(self, df: DataFrame, name: str, table: tuple[str, str],
                    partition_by: list[str] | None = None) -> StreamingQuery:
        writer = (df.writeStream.queryName(name).format(self.cfg.lake_format)
                  .outputMode("append").option("checkpointLocation", self.cfg.checkpoint(name)))
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        log.info("starting %s -> %s", name, self.path(table))
        return self._trigger(writer).start(self.path(table))

    def _start_foreach(self, df: DataFrame, name: str, fn: Callable[[DataFrame, int], None],
                       output_mode: str) -> StreamingQuery:
        writer = (df.writeStream.queryName(name).outputMode(output_mode)
                  .option("checkpointLocation", self.cfg.checkpoint(name)).foreachBatch(fn))
        log.info("starting %s (foreachBatch, %s mode)", name, output_mode)
        return self._trigger(writer).start()

    def upsert(self, batch_df: DataFrame, table: tuple[str, str], keys: list[str]) -> None:
        """Insert-or-update rows by key. Delta: an atomic MERGE. Parquet (tests only):
        rewrite the small table with the new rows replacing old ones."""
        if batch_df.isEmpty():
            return
        path = self.path(table)
        if not self.table_exists(table):
            batch_df.write.format(self.cfg.lake_format).mode("append").save(path)
            return
        if self.cfg.is_delta:
            from delta.tables import DeltaTable

            cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
            (DeltaTable.forPath(self.spark, path).alias("t")
             .merge(batch_df.alias("s"), cond)
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        else:
            existing = self.read_table(table)
            merged = (existing.join(batch_df.select(*keys), keys, "left_anti")
                      .unionByName(batch_df)).localCheckpoint(eager=True)
            merged.write.format(self.cfg.lake_format).mode("overwrite").save(path)

    # ------------------------------------------------------------------ bronze
    def start_bronze_trades(self) -> StreamingQuery:
        df = T.to_bronze(self.kafka_stream(self.cfg.trades_topic))
        return self._start_sink(df, "bronze_trades", BRONZE_TRADES, ["ingest_date"])

    def start_bronze_dlq(self) -> StreamingQuery:
        df = T.to_bronze(self.kafka_stream(self.cfg.dlq_topic))
        return self._start_sink(df, "bronze_dlq", BRONZE_DLQ, ["ingest_date"])

    # ------------------------------------------------------------------ silver
    def _checked(self) -> DataFrame:
        return T.with_quality(T.parse_trades(self.read_stream(BRONZE_TRADES)))

    def start_silver(self) -> StreamingQuery:
        silver = (
            T.to_silver(self._checked())
            # Keep de-dup state for `watermark_delay` of event time. Trades older than
            # the watermark are dropped and counted (rows_dropped_by_watermark).
            .withWatermark("trade_time", self.cfg.watermark_delay)
            # trade_id is unique per product. Duplicates come from reconnects
            # (last_match), REST backfill overlap and producer retries.
            .dropDuplicatesWithinWatermark(["product_id", "trade_id"])
        )
        return self._start_sink(silver, "silver_trades", SILVER_TRADES, ["trade_date"])

    def start_quarantine(self) -> StreamingQuery:
        return self._start_sink(T.to_quarantine(self._checked()), "silver_quarantine",
                                QUARANTINE, ["ingest_date"])

    # ------------------------------------------------------------------ gold
    def start_candles(self) -> StreamingQuery:
        silver = self.read_stream(SILVER_TRADES).withWatermark(
            "trade_time", self.cfg.watermark_delay)
        candles = T.candles(silver, self.cfg.candle_window)

        def handle(batch_df: DataFrame, _batch_id: int) -> None:
            # Update mode: every batch re-emits the candles that changed, so the
            # current minute is live; a candle is final once the watermark passes it.
            self.upsert(batch_df.withColumn("processed_at", F.current_timestamp()),
                        GOLD_CANDLES, CANDLE_KEYS)

        return self._start_foreach(candles, "gold_candles_1m", handle, output_mode="update")

    def start_large_trades(self) -> StreamingQuery:
        alerts = T.large_trades(self.read_stream(SILVER_TRADES), self.cfg.large_trade_usd,
                                self.cfg.large_trade_default_usd)
        return self._start_sink(alerts, "gold_large_trades", GOLD_LARGE, ["trade_date"])

    # ------------------------------------------------------------------ orchestration
    def start_all(self) -> list[StreamingQuery]:
        running = [self.start_bronze_trades(), self.start_bronze_dlq()]
        self.wait_for_table(BRONZE_TRADES, running)
        running += [self.start_silver(), self.start_quarantine()]
        self.wait_for_table(SILVER_TRADES, running)
        running += [self.start_candles(), self.start_large_trades()]
        log.info("running %d queries: %s", len(running), [q.name for q in running])
        return running

    def run_once(self) -> None:
        """AVAILABLE_NOW mode (CI, backfills): process everything available, layer by
        layer, then stop. Same queries and checkpoints as the streaming mode."""
        for start in (self.start_bronze_trades, self.start_bronze_dlq):
            self._await(start())
        if not self.table_exists(BRONZE_TRADES):
            raise RuntimeError("no trades in the topic")
        for start in (self.start_silver, self.start_quarantine):
            self._await(start())
        for start in (self.start_candles, self.start_large_trades):
            self._await(start())

    @staticmethod
    def _await(query: StreamingQuery) -> None:
        query.awaitTermination()
        if query.exception() is not None:
            raise RuntimeError(f"query {query.name} failed: {query.exception()}")

    def run_forever(self) -> None:
        running = self.start_all()
        self.spark.streams.awaitAnyTermination()
        failed = [q for q in running if q.exception() is not None]
        if failed:
            raise RuntimeError(f"query {failed[0].name} failed: {failed[0].exception()}")
