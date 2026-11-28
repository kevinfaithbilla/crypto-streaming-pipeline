"""Download the Kafka, Delta and Azure jars at image build time, so the
container starts fast and does not depend on Maven Central at run time."""

from __future__ import annotations

from .config import Config
from .session import build_session

if __name__ == "__main__":
    spark = build_session(Config(lake_format="delta"), app_name="prefetch-jars")
    spark.range(1).count()
    spark.stop()
    print("jars cached")
