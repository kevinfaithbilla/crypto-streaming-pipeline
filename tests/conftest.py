from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for sub in ("producer", "spark", "dashboard", "tests"):
    sys.path.insert(0, str(ROOT / sub))

# Spark workers must use the same Python as the test runner.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
os.environ.setdefault("SPARK_LOG_LEVEL", "ERROR")

# TEST_WITH_DELTA=1 (CI, Docker image) runs against real Delta Lake jars.
# Without it the lake is plain parquet and Delta-only tests are skipped.
WITH_DELTA = os.environ.get("TEST_WITH_DELTA", "0") == "1"
if not WITH_DELTA:
    os.environ["SPARK_JARS_PACKAGES"] = ""


@pytest.fixture(scope="session")
def lake_format() -> str:
    return "delta" if WITH_DELTA else "parquet"


@pytest.fixture(scope="session")
def spark(lake_format):
    from streaming.config import Config
    from streaming.session import build_session

    session = build_session(Config(lake_format=lake_format), app_name="tests")
    yield session
    session.stop()
