"""Pipeline health: every micro-batch's progress -> a small Delta table.

Written with delta-rs (the `deltalake` package) from the driver, buffered,
so the dashboard can show events/sec, batch duration, consumer lag and rows
dropped by the watermark without touching Spark.
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import UTC, datetime

import pyarrow as pa
from pyspark.sql.streaming import StreamingQueryListener

log = logging.getLogger(__name__)

METRICS_SCHEMA = pa.schema([
    ("recorded_at", pa.timestamp("us", tz="UTC")),
    ("query_name", pa.string()),
    ("batch_id", pa.int64()),
    ("num_input_rows", pa.int64()),
    ("input_rows_per_second", pa.float64()),
    ("processed_rows_per_second", pa.float64()),
    ("batch_duration_ms", pa.int64()),
    ("rows_dropped_by_watermark", pa.int64()),
    ("state_rows", pa.int64()),
    ("kafka_max_offsets_behind", pa.int64()),
    ("watermark", pa.string()),
])


def _ts(value: str | None) -> datetime:
    if not value:
        return datetime.now(UTC)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _int(value) -> int | None:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def progress_record(p) -> dict:
    """Flatten a StreamingQueryProgress into one metrics row."""
    ops = list(p.stateOperators or [])
    behind = [_int((s.metrics or {}).get("maxOffsetsBehindLatest")) for s in (p.sources or [])]
    behind = [b for b in behind if b is not None]
    duration = (p.durationMs or {}).get("triggerExecution")
    return {
        "recorded_at": _ts(p.timestamp),
        "query_name": p.name or str(p.id),
        "batch_id": int(p.batchId),
        "num_input_rows": int(p.numInputRows or 0),
        "input_rows_per_second": float(p.inputRowsPerSecond or 0.0),
        "processed_rows_per_second": float(p.processedRowsPerSecond or 0.0),
        "batch_duration_ms": int(duration) if duration is not None else None,
        "rows_dropped_by_watermark": sum(int(o.numRowsDroppedByWatermark or 0) for o in ops),
        "state_rows": sum(int(o.numRowsTotal or 0) for o in ops),
        "kafka_max_offsets_behind": max(behind) if behind else None,
        "watermark": (p.eventTime or {}).get("watermark"),
    }


class DeltaMetricsWriter:
    def __init__(self, path: str, storage_options: dict[str, str] | None = None,
                 flush_every_s: float = 20.0, max_rows: int = 200):
        self.path = path
        self.storage_options = storage_options or None
        self.flush_every_s = flush_every_s
        self.max_rows = max_rows
        self._rows: list[dict] = []
        self._last_flush = time.monotonic()
        self._lock = threading.Lock()

    def add(self, row: dict) -> None:
        with self._lock:
            self._rows.append(row)
            due = (len(self._rows) >= self.max_rows
                   or time.monotonic() - self._last_flush >= self.flush_every_s)
        if due:
            self.flush()

    def flush(self) -> int:
        from deltalake import write_deltalake

        with self._lock:
            rows, self._rows = self._rows, []
            self._last_flush = time.monotonic()
        if not rows:
            return 0
        try:
            table = pa.Table.from_pylist(rows, schema=METRICS_SCHEMA)
            write_deltalake(self.path, table, mode="append",
                            storage_options=self.storage_options)
        except Exception as exc:  # metrics must never break the pipeline
            log.warning("could not write %d metric rows: %s", len(rows), exc)
            return 0
        return len(rows)


class MetricsListener(StreamingQueryListener):
    def __init__(self, writer: DeltaMetricsWriter):
        self.writer = writer

    def onQueryStarted(self, event) -> None:
        log.info("query started: %s", event.name)

    def onQueryProgress(self, event) -> None:
        try:
            row = progress_record(event.progress)
            if row["num_input_rows"]:
                log.info("%-18s batch %-5d rows=%-6d %.1f rows/s %s ms", row["query_name"],
                         row["batch_id"], row["num_input_rows"],
                         row["processed_rows_per_second"], row["batch_duration_ms"])
            self.writer.add(row)
        except Exception as exc:
            log.warning("metrics error: %s", exc)

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        self.writer.flush()
        if event.exception:
            log.error("query %s failed: %s", event.id, event.exception)
