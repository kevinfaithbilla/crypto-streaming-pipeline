FROM python:3.11-slim-bookworm

# Spark 3.5 runs on Java 17; procps provides `ps`, used by Spark's launch scripts.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SPARK_IVY_DIR=/opt/ivy \
    TZ=UTC

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY streaming ./streaming
# Resolve the Kafka connector, Delta Lake and hadoop-azure jars once, at build time.
RUN python -m streaming.prefetch_jars

CMD ["python", "-m", "streaming.main"]
