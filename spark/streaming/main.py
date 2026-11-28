"""Entry point: python -m streaming.main"""

from __future__ import annotations

import logging
import os
import sys

from .config import Config
from .metrics import DeltaMetricsWriter, MetricsListener
from .pipeline import Pipeline
from .session import build_session


def main() -> int:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)  # one line per Py4J call otherwise
    log = logging.getLogger("streaming")
    cfg = Config.from_env()
    log.info("lake=%s format=%s broker=%s", cfg.lake_root, cfg.lake_format,
             "Azure Event Hubs" if cfg.using_eventhubs else cfg.kafka_bootstrap)

    spark = build_session(cfg)
    writer = DeltaMetricsWriter(cfg.path("_ops", "pipeline_metrics"), cfg.storage_options())
    spark.streams.addListener(MetricsListener(writer))
    try:
        pipeline = Pipeline(spark, cfg)
        if cfg.available_now:
            pipeline.run_once()
        else:
            pipeline.run_forever()
    except KeyboardInterrupt:
        log.info("stopping")
    finally:
        for q in spark.streams.active:
            q.stop()
        writer.flush()
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
