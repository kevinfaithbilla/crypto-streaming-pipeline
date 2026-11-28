"""Read the Delta Lake tables with delta-rs (no Spark needed in the dashboard).

Works for the local lake (/data/lake) and for Azure Data Lake Storage Gen2
(abfss://lake@<account>.dfs.core.windows.net) when AZURE_STORAGE_* is set.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

DECIMAL_COLUMNS = ["open", "high", "low", "close", "volume", "quote_volume_usd", "vwap",
                   "buy_volume", "sell_volume", "max_trade_usd", "price", "size",
                   "notional_usd", "threshold_usd"]


@dataclass(frozen=True)
class Lake:
    root: str = "/data/lake"
    storage_options: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_env(cls) -> Lake:
        opts = {}
        if os.getenv("AZURE_STORAGE_ACCOUNT") and os.getenv("AZURE_STORAGE_KEY"):
            opts = {"account_name": os.environ["AZURE_STORAGE_ACCOUNT"],
                    "account_key": os.environ["AZURE_STORAGE_KEY"]}
        return cls(os.getenv("LAKE_ROOT", "/data/lake").rstrip("/"), opts)

    def _table(self, name: str) -> DeltaTable | None:
        try:
            return DeltaTable(f"{self.root}/{name}", storage_options=self.storage_options or None)
        except (TableNotFoundError, FileNotFoundError, OSError):
            return None

    def read(self, name: str, columns: list[str] | None = None) -> pd.DataFrame:
        dt = self._table(name)
        if dt is None:
            return pd.DataFrame(columns=columns or [])
        df = dt.to_pandas(columns=columns)
        for col in DECIMAL_COLUMNS:  # exact decimals in the lake, floats for charts
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce").astype(float)
        return df

    def count(self, name: str) -> int:
        """Row count from the Delta log statistics (no data files are read)."""
        dt = self._table(name)
        if dt is None:
            return 0
        actions = pa.table(dt.get_add_actions(flatten=True))
        if "num_records" in actions.column_names:
            values = actions.column("num_records").to_pylist()
            if all(v is not None for v in values):
                return int(sum(values))
        return len(dt.to_pandas(columns=[dt.schema().fields[0].name]))


def recent(df: pd.DataFrame, column: str, minutes: int,
           now: datetime | None = None) -> pd.DataFrame:
    if df.empty or column not in df.columns:
        return df
    now = now or datetime.now(UTC)
    ts = pd.to_datetime(df[column], utc=True)
    return df[ts >= now - timedelta(minutes=minutes)]
