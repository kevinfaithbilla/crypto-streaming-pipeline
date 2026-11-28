"""Settings from environment variables (see .env.example)."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field

_ENDPOINT_RE = re.compile(r"Endpoint=sb://([^/;]+)/?", re.IGNORECASE)

DEFAULT_LARGE_TRADE_USD = "BTC-USD:100000,ETH-USD:50000,SOL-USD:25000"


def _env(env: Mapping[str, str], key: str, default: str) -> str:
    value = env.get(key)
    return value if value not in (None, "") else default


def parse_thresholds(spec: str) -> dict[str, float]:
    """'BTC-USD:100000,ETH-USD:50000' -> {'BTC-USD': 100000.0, ...}"""
    out: dict[str, float] = {}
    for part in filter(None, (p.strip() for p in spec.split(","))):
        product, _, value = part.partition(":")
        out[product.strip()] = float(value)
    return out


@dataclass(frozen=True)
class Config:
    lake_root: str = "/data/lake"
    checkpoint_root: str = "/data/checkpoints"
    lake_format: str = "delta"

    kafka_bootstrap: str = "redpanda:9092"
    eventhubs_connection_string: str = field(default="", repr=False)
    trades_topic: str = "crypto-trades"
    dlq_topic: str = "crypto-trades-dlq"
    starting_offsets: str = "earliest"
    max_offsets_per_trigger: int = 50000

    trigger_interval: str = "10 seconds"
    available_now: bool = False      # process what is there, then stop (tests/backfills)
    max_files_per_trigger: int = 0   # 0 = source default
    watermark_delay: str = "30 seconds"
    candle_window: str = "1 minute"
    large_trade_usd: dict[str, float] = field(
        default_factory=lambda: parse_thresholds(DEFAULT_LARGE_TRADE_USD))
    large_trade_default_usd: float = 50000.0

    azure_storage_account: str = ""
    azure_storage_key: str = field(default="", repr=False)

    def path(self, layer: str, table: str) -> str:
        return f"{self.lake_root.rstrip('/')}/{layer}/{table}"

    def checkpoint(self, query_name: str) -> str:
        return f"{self.checkpoint_root.rstrip('/')}/{query_name}"

    @property
    def is_delta(self) -> bool:
        return self.lake_format == "delta"

    @property
    def using_eventhubs(self) -> bool:
        return bool(self.eventhubs_connection_string)

    def kafka_options(self) -> dict[str, str]:
        if self.using_eventhubs:
            match = _ENDPOINT_RE.search(self.eventhubs_connection_string)
            if not match:
                raise ValueError("EVENTHUBS_CONNECTION_STRING has no Endpoint=sb://...")
            password = self.eventhubs_connection_string.replace('"', '\\"')
            return {
                "kafka.bootstrap.servers": f"{match.group(1)}:9093",
                "kafka.security.protocol": "SASL_SSL",
                "kafka.sasl.mechanism": "PLAIN",
                "kafka.sasl.jaas.config": (
                    "org.apache.kafka.common.security.plain.PlainLoginModule required "
                    f'username="$ConnectionString" password="{password}";'),
                "kafka.request.timeout.ms": "60000",
                "kafka.session.timeout.ms": "30000",
            }
        return {"kafka.bootstrap.servers": self.kafka_bootstrap}

    def storage_options(self) -> dict[str, str]:
        """delta-rs (deltalake) options for ADLS; empty for the local lake."""
        if self.azure_storage_account and self.azure_storage_key:
            return {"account_name": self.azure_storage_account,
                    "account_key": self.azure_storage_key}
        return {}

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Config:
        env = os.environ if env is None else env
        d = cls()
        return cls(
            lake_root=_env(env, "LAKE_ROOT", d.lake_root),
            checkpoint_root=_env(env, "CHECKPOINT_ROOT", d.checkpoint_root),
            lake_format=_env(env, "LAKE_FORMAT", d.lake_format),
            kafka_bootstrap=_env(env, "KAFKA_BOOTSTRAP_SERVERS", d.kafka_bootstrap),
            eventhubs_connection_string=_env(env, "EVENTHUBS_CONNECTION_STRING", "").strip(),
            trades_topic=_env(env, "TRADES_TOPIC", d.trades_topic),
            dlq_topic=_env(env, "DLQ_TOPIC", d.dlq_topic),
            starting_offsets=_env(env, "STARTING_OFFSETS", d.starting_offsets),
            max_offsets_per_trigger=int(_env(env, "MAX_OFFSETS_PER_TRIGGER",
                                             str(d.max_offsets_per_trigger))),
            trigger_interval=_env(env, "TRIGGER_INTERVAL", d.trigger_interval),
            available_now=_env(env, "AVAILABLE_NOW", "false").lower() == "true",
            max_files_per_trigger=int(_env(env, "MAX_FILES_PER_TRIGGER", "0")),
            watermark_delay=_env(env, "WATERMARK_DELAY", d.watermark_delay),
            candle_window=_env(env, "CANDLE_WINDOW", d.candle_window),
            large_trade_usd=parse_thresholds(_env(env, "LARGE_TRADE_USD",
                                                  DEFAULT_LARGE_TRADE_USD)),
            large_trade_default_usd=float(_env(env, "LARGE_TRADE_DEFAULT_USD", "50000")),
            azure_storage_account=_env(env, "AZURE_STORAGE_ACCOUNT", ""),
            azure_storage_key=_env(env, "AZURE_STORAGE_KEY", ""),
        )
