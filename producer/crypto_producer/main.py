"""Coinbase trades -> Kafka (Redpanda locally, Azure Event Hubs in the cloud).

    python -m crypto_producer                         # live websocket feed
    python -m crypto_producer --record frames.jsonl   # live + save raw frames
    python -m crypto_producer --replay frames.jsonl   # re-send saved frames (tests/CI)
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys
from pathlib import Path

from .feed import WS_URL, Backfiller, run_feed
from .kafka_io import KafkaSink, ensure_topics, producer_config, using_eventhubs
from .router import TradeRouter

log = logging.getLogger("crypto_producer")


class RecordingRouter(TradeRouter):
    """Also appends every raw frame to a file (for replays and bug reports)."""

    record_file = None

    def handle_frame(self, raw, source="ws"):
        if self.record_file is not None and source == "ws":
            text = raw.decode() if isinstance(raw, bytes) else raw
            self.record_file.write(text.replace("\n", " ") + "\n")
        return super().handle_frame(raw, source)


def replay(router: TradeRouter, path: str) -> int:
    n = 0
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                router.handle_frame(line.rstrip("\n"))
                n += 1
    return n


async def run_live(router: TradeRouter, products: list[str], backfill: bool) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    backfiller = Backfiller(router) if backfill else None
    await run_feed(router, products, stop, url=os.getenv("COINBASE_WS_URL", WS_URL),
                   backfiller=backfiller)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--products", default=os.getenv("PRODUCTS", "BTC-USD,ETH-USD,SOL-USD"))
    parser.add_argument("--replay", default=os.getenv("REPLAY_FILE", ""))
    parser.add_argument("--record", default=os.getenv("RECORD_FILE", ""))
    parser.add_argument("--no-backfill", action="store_true",
                        default=os.getenv("BACKFILL", "true").lower() != "true")
    args = parser.parse_args(argv)

    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    products = [p.strip() for p in args.products.split(",") if p.strip()]
    trades_topic = os.getenv("TRADES_TOPIC", "crypto-trades")
    dlq_topic = os.getenv("DLQ_TOPIC", "crypto-trades-dlq")

    config = producer_config()
    log.info("broker=%s (%s) products=%s", config["bootstrap.servers"],
             "Azure Event Hubs" if using_eventhubs() else "Kafka/Redpanda", products)
    if not using_eventhubs() and os.getenv("CREATE_TOPICS", "true").lower() == "true":
        ensure_topics(config["bootstrap.servers"],
                      {trades_topic: int(os.getenv("TRADES_PARTITIONS", "3")), dlq_topic: 1})

    sink = KafkaSink(config)
    router = RecordingRouter(sink, trades_topic, dlq_topic, set(products))
    record = None
    if args.record:
        Path(args.record).parent.mkdir(parents=True, exist_ok=True)
        record = open(args.record, "a", encoding="utf-8")  # noqa: SIM115
        router.record_file = record
    try:
        if args.replay:
            n = replay(router, args.replay)
            log.info("replayed %d frames: %s", n, router.stats.as_dict())
        else:
            asyncio.run(run_live(router, products, backfill=not args.no_backfill))
    finally:
        remaining = sink.flush(30)
        if record:
            record.close()
        log.info("final stats %s delivered=%d failed=%d undelivered=%d",
                 router.stats.as_dict(), sink.delivered, sink.failed, remaining)
    return 1 if sink.failed or remaining else 0


if __name__ == "__main__":
    sys.exit(main())
