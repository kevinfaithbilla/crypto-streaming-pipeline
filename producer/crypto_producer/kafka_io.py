"""Kafka client settings (local Redpanda or Azure Event Hubs) and the sink.

Azure Event Hubs exposes a Kafka endpoint on port 9093. A Kafka client only
needs SASL_SSL + PLAIN with the literal user name ``$ConnectionString`` and the
connection string as password, so the same code runs against both brokers.
"""

from __future__ import annotations

import json
import logging
import os
import re
from collections.abc import Mapping
from typing import Any, Protocol

log = logging.getLogger(__name__)
_ENDPOINT_RE = re.compile(r"Endpoint=sb://([^/;]+)/?", re.IGNORECASE)


def eventhubs_bootstrap(connection_string: str) -> str:
    """'Endpoint=sb://ns.servicebus.windows.net/;...' -> 'ns.servicebus.windows.net:9093'"""
    match = _ENDPOINT_RE.search(connection_string)
    if not match:
        raise ValueError("Event Hubs connection string has no 'Endpoint=sb://...' part")
    return f"{match.group(1)}:9093"


def producer_config(env: Mapping[str, str] | None = None) -> dict[str, Any]:
    env = os.environ if env is None else env
    conn = env.get("EVENTHUBS_CONNECTION_STRING", "").strip()
    common: dict[str, Any] = {
        "client.id": "coinbase-producer",
        "acks": "all",
        "linger.ms": 20,
        "compression.type": "none",  # Event Hubs Standard tier rejects compressed batches
        "message.timeout.ms": 60000,
    }
    if conn:
        return {**common,
                "bootstrap.servers": eventhubs_bootstrap(conn),
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": "$ConnectionString",
                "sasl.password": conn,
                "request.timeout.ms": 60000}
    return {**common,
            "bootstrap.servers": env.get("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"),
            # Idempotent producer: broker-side retries can't create duplicates.
            "enable.idempotence": True}


def using_eventhubs(env: Mapping[str, str] | None = None) -> bool:
    env = os.environ if env is None else env
    return bool(env.get("EVENTHUBS_CONNECTION_STRING", "").strip())


class Sink(Protocol):
    def send(self, topic: str, key: str, value: dict) -> None: ...
    def poll(self) -> None: ...
    def flush(self, timeout: float = 30) -> int: ...


class KafkaSink:
    def __init__(self, config: dict[str, Any]) -> None:
        from confluent_kafka import Producer

        self._producer = Producer(config)
        self.delivered = 0
        self.failed = 0

    def _on_delivery(self, err, _msg) -> None:
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            log.error("delivery failed: %s", err)

    def send(self, topic: str, key: str, value: dict) -> None:
        payload = json.dumps(value, separators=(",", ":")).encode()
        while True:
            try:
                self._producer.produce(topic, key=key.encode(), value=payload,
                                       on_delivery=self._on_delivery)
                break
            except BufferError:  # local queue full: let it drain
                self._producer.poll(0.5)
        self._producer.poll(0)

    def poll(self) -> None:
        self._producer.poll(0)

    def flush(self, timeout: float = 30) -> int:
        return self._producer.flush(timeout)


def ensure_topics(bootstrap: str, topics: dict[str, int]) -> None:
    """Create topics on the local broker (Event Hubs topics come from Terraform)."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=30).topics)
    new = [NewTopic(name, num_partitions=parts, replication_factor=1,
                    config={"retention.ms": str(24 * 3600 * 1000)})
           for name, parts in topics.items() if name not in existing]
    if not new:
        return
    for name, fut in admin.create_topics(new).items():
        try:
            fut.result()
            log.info("created topic %s", name)
        except Exception as exc:  # created concurrently: fine
            log.info("topic %s: %s", name, exc)
