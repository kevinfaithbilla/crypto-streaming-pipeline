# Real-Time Crypto Market Data Streaming Pipeline

![CI](https://github.com/kevinfaithbilla/crypto-streaming-pipeline/actions/workflows/ci.yml/badge.svg)

A streaming data pipeline that ingests **live trades from the Coinbase Exchange public
WebSocket** (BTC-USD, ETH-USD, SOL-USD), moves them through **Kafka (Redpanda locally,
Azure Event Hubs in the cloud)**, processes them with **Spark Structured Streaming** into a
**Delta Lake medallion** (bronze, silver, gold), and serves a **live Streamlit dashboard**
with 1-minute OHLCV candles, VWAP, buy/sell volume, large-trade alerts and pipeline health.

It runs on a laptop with one command (`docker compose up -d --build`, about 3 GB of RAM), and
on Azure (Event Hubs + ADLS Gen2 + Container Instances) with Terraform.

**Deployed on Azure (Run 3, 82 min, Event Hubs + ADLS Gen2 + Container Instances):** 78,567 trades,
$46.25M of volume, 0 dead-lettered, 0 quarantined, 0 consumer lag, trade → candle latency
p50 55 s / p95 90 s on 1.5 vCPU.
**On a laptop (Run 2, 55 min):** 42,870 trades, $38M of volume, 0 lost, 0 quarantined,
trade → candle latency p50 25 s / p95 58 s on an 8 GB MacBook Air.
[All results ↓](#results)

![Dashboard](docs/images/dashboard.png)

> Market data only: the project reads the public feed. No trading, no API keys, no account.

---

## Architecture

```mermaid
flowchart LR
    CB["Coinbase Exchange<br/>WebSocket: matches + heartbeat<br/>REST: backfill after gaps"]
    P["Python producer<br/>pydantic validation<br/>reconnect + backoff<br/>gap detection"]
    K[("Kafka API<br/>Redpanda (local)<br/>Event Hubs (Azure)")]
    DLQ[("crypto-trades-dlq")]
    subgraph Spark["Spark Structured Streaming (PySpark 3.5)"]
      B["bronze.trades / bronze.dlq<br/>raw, as received"]
      S["silver.trades<br/>typed, decimals<br/>dedup by trade_id<br/>30 s watermark"]
      Q["quarantine.trades<br/>failed quality rules"]
      G1["gold.candles_1m<br/>OHLCV, VWAP, buy/sell vol<br/>MERGE upsert"]
      G2["gold.large_trades<br/>alerts"]
      M["_ops.pipeline_metrics<br/>events/s, lag, late rows"]
    end
    D["Streamlit dashboard<br/>(delta-rs, no Spark)"]
    LAKE[("Delta Lake<br/>local disk or ADLS Gen2")]

    CB --> P -->|valid trades| K
    P -->|malformed| DLQ
    K --> B --> S --> G1
    S --> G2
    B --> Q
    DLQ --> B
    B & S & G1 & G2 & Q & M --- LAKE
    LAKE --> D
```

| Layer | Table | What it holds | Write mode |
|---|---|---|---|
| Bronze | `bronze/trades`, `bronze/dlq` | Kafka records exactly as received, plus topic/partition/offset | append |
| Silver | `silver/trades` | Typed trades (`DECIMAL(28,10)` prices), aggressor side, ingest latency; one row per `(product_id, trade_id)` | append, de-duplicated |
| Quarantine | `quarantine/trades` | Rows that failed a quality rule, with the reason and raw payload | append |
| Gold | `gold/candles_1m` | 1-minute open/high/low/close, volume, VWAP, trade count, taker buy/sell volume, largest trade, latency | MERGE on `(product_id, window_start)` |
| Gold | `gold/large_trades` | Trades at or above a per-product USD threshold | append |
| Ops | `_ops/pipeline_metrics` | One row per micro-batch per query: rows/s, batch duration, Kafka offsets behind, rows dropped by the watermark | append (delta-rs) |

---

## Design decisions

**Why a watermark (30 s).** Candles are computed in *event time* (the exchange's trade
time), not arrival time. Trades can arrive late, for example after a WebSocket reconnect
or from the REST backfill. The watermark tells Spark how long to keep a 1-minute window
open for late trades, and how long to keep de-duplication state. Rows older than the
watermark are dropped and **counted** (`rows_dropped_by_watermark`, shown on the
dashboard), not silently lost. 30 seconds fits this feed: trades normally arrive within
milliseconds, and memory stays bounded.

**Exactly-once.** Each query has its own checkpoint holding Kafka offsets and state. Delta
sinks commit one atomic version per micro-batch and record the batch id, so a batch that
is replayed after a crash is skipped. The candle table is written with a Delta `MERGE`
keyed on `(product_id, window_start)`. A replayed batch produces the same values, so the
write is idempotent. `trade_id` de-duplication removes the duplicates the source itself
creates: the `last_match` message on every reconnect, overlap between REST backfill and
WebSocket, and producer retries. The local producer is also an idempotent Kafka producer.

**DLQ vs quarantine.** There are two lines of defence, each counted separately.
- *Producer DLQ* (`crypto-trades-dlq` topic → `bronze/dlq`): frames that are not JSON or
  that fail the pydantic contract (missing fields, non-positive price, wrong product).
  They are kept with the error and raw text, so the stream never stops on bad input.
- *Spark quarantine* (`quarantine/trades`): the same rules re-checked in Spark (defence in
  depth, in case another producer writes to the topic), plus schema-version and timestamp
  checks.

**Gaps and backfill.** Coinbase trade ids increase per product. The producer tracks the last
id per product, and heartbeats carry `last_trade_id`. After a reconnect or a detected gap,
it fetches recent trades from the public REST API and publishes the missed ones. Duplicates
from the overlap are removed in silver.

**Money as decimals.** Prices and sizes arrive as strings. They are parsed into
`DECIMAL(28,10)`, so volume, notional and VWAP sums have no floating-point drift. The
dashboard converts them to floats only for charting.

**Lean on 8 GB RAM.** Redpanda is one C++ binary (no ZooKeeper, no JVM broker). Spark runs a
single `local[2]` driver with 1 GB of heap and 4 shuffle partitions. The dashboard reads Delta
with **delta-rs**, so it doesn't need a second JVM.

**Least privilege on Azure.** The producer gets a *send-only* Event Hubs key, Spark a
*listen-only* key. Secrets are ACI *secure* environment variables, which are not visible in
the portal. Nothing is exposed to the internet (no public IP on the container group).

---

## Run locally

Requirements: Docker Desktop, with **Settings → Resources → Memory** set to about 5 GB.

```bash
git clone https://github.com/kevinfaithbilla/crypto-streaming-pipeline.git
cd crypto-streaming-pipeline
docker compose up -d --build        # or: make up
```

The first build takes about 5–10 minutes because it downloads Spark and the Delta and
Kafka jars. Then open:

| What | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| Spark UI (Structured Streaming tab) | http://localhost:4040 |

The first candles appear about 1 minute after start-up. Useful commands:

```bash
docker compose logs -f producer spark   # live logs
make report                             # stop ingestion and print measured results
make up                                 # start again (resumes from the checkpoints)
make clean                              # delete all local data and checkpoints
```

Optional settings (products, thresholds, watermark, trigger interval) are in `.env.example`.

---

## Run on Azure (about 1 hour, then destroy)

Works on any Azure subscription. Run 3 below used a Pay-As-You-Go subscription in East US.
Resources: Event Hubs **Standard** (the Basic tier has no Kafka endpoint), an ADLS Gen2
storage account, and one Container Instances group with **2 vCPU in total** (producer
0.5 + Spark 1.5), small enough for the Azure for Students vCPU quota too. No Databricks.

![Azure resource group](docs/images/azure-resources.png)

1. **Publish the images.** Push the repo to GitHub. The `images` workflow builds the
   producer, Spark and dashboard images and pushes them to `ghcr.io`. Then, for each
   package, open **GitHub → Packages → Package settings → Change visibility → Public**, so
   Container Instances can pull them without a registry password.
2. **Open Azure Cloud Shell** (Bash) at portal.azure.com, then:
   ```bash
   git clone https://github.com/kevinfaithbilla/crypto-streaming-pipeline.git
   cd crypto-streaming-pipeline
   ./scripts/azure_allowed_regions.sh             # student accounts may only use a few regions
   ./scripts/azure_deploy.sh <region> kevinfaithbilla
   ```
3. **Watch it run:** the deploy script prints the `az container logs` commands.
4. **Dashboard on the cloud lake:**
   `./scripts/azure_dashboard_env.sh > dashboard.env`. Download `dashboard.env` from Cloud
   Shell (Manage files → Download), copy it to `.env` on your laptop, then run
   `docker compose up -d --build dashboard` and open http://localhost:8501.
5. **Measure, take screenshots, then tear down everything:**
   ```bash
   az container stop -g rg-crypto-streaming -n aci-crypto-pipeline
   # on the laptop, with the .env from step 4 loaded:
   docker compose run --rm --no-deps -e LAKE_ROOT -e AZURE_STORAGE_ACCOUNT -e AZURE_STORAGE_KEY \
     spark python -m streaming.tools report
   ./scripts/azure_destroy.sh
   ```
   Cloud Shell without a storage account is ephemeral: after a timeout the clone and the
   Terraform state are gone. In that case delete the resource group directly with
   `az group delete -n rg-crypto-streaming --yes`.
   Delete `dashboard.env` / `.env` afterwards: they contain a storage key.

**Event Hubs and Kafka compression.** Event Hubs supports Kafka compression only in the
Premium and Dedicated tiers. On Standard, the first deploy failed: every gzip batch was rejected
with `UNSUPPORTED_FOR_MESSAGE_FORMAT`. The producer now sends uncompressed batches
(`compression.type: none` in `producer/crypto_producer/kafka_io.py`).

**Cost notes.** Event Hubs Standard is billed per throughput-unit hour, Container Instances
per vCPU-second and GB-second, and storage per GB stored and per operation. Set a budget
alert before deploying (Run 3 used a $5 monthly budget with alerts at 50% and 100%) and check
the exact amount in **Cost Management** after the run. Check prices for your region on the
[Event Hubs](https://azure.microsoft.com/pricing/details/event-hubs/) and
[Container Instances](https://azure.microsoft.com/pricing/details/container-instances/)
pricing pages.

---

## Tests and CI

```bash
pip install -r requirements-dev.txt
python -m pytest -q          # parquet lake, no extra downloads
TEST_WITH_DELTA=1 python -m pytest -q   # same tests on real Delta Lake (downloads jars)
ruff check .
```

| Test file | Covers |
|---|---|
| `test_producer.py` | pydantic contract (7 invalid cases), DLQ routing, gap/duplicate detection, backoff, Event Hubs config, and a **real local WebSocket server** that drops the connection: the client reconnects and backfills without losing a trade |
| `test_transforms.py` | parsing of real producer output, every quality rule, **candle math checked against a hand calculation** (OHLC with same-microsecond tie-break, VWAP, taker buy/sell split), per-product alert thresholds, DLQ parsing |
| `test_streaming_e2e.py` | all streaming queries with checkpoints: de-duplication, a late trade dropped by the watermark, quarantine, **streamed candles equal to batch-computed candles**, health metrics, and a **restart that writes nothing twice** |
| `test_dashboard.py` | renders the Streamlit app against a Delta lake built from pipeline output |

GitHub Actions (`.github/workflows/ci.yml`) runs ruff, pytest on parquet **and** on Delta,
an end-to-end job (Docker images, Redpanda, producer replay, Spark on Delta, report checks),
and `terraform fmt -check` + `terraform validate`.

---

## Results

<!-- RESULTS:START -->
Every number below was produced by `python -m streaming.tools report`, which computes it
from the Delta tables after a real run on the live Coinbase feed. Nothing is estimated.

### Run 1: 8.3-hour soak test on a laptop (27 Nov 2026, BTC-USD / ETH-USD / SOL-USD)

The pipeline ran from 10:03 to 18:21 UTC on an 8 GB MacBook Air with Docker limited to 5 GB.
The laptop **went to sleep several times** during the run. That makes it a realistic
failure test, but the throughput and latency figures are not steady-state numbers.

| Metric | Value |
|---|---|
| Trades ingested (bronze) | **69,370** |
| Trades in silver (valid, de-duplicated) | **68,574** |
| Duplicates removed (`trade_id`) | ≤ 63 (see note) |
| Quarantined by Spark quality rules | 733, all `future_timestamp` (see below) |
| Producer DLQ messages | 0 |
| 1-minute candles (gold) | 242 |
| Large-trade alerts | 12 |
| Trades by product | BTC-USD 46,168 · ETH-USD 12,553 · SOL-USD 9,853 |
| USD volume processed | BTC-USD $35.79M · ETH-USD $13.00M · SOL-USD $3.11M |
| WebSocket reconnects (producer stats) | 25 |
| Trades recovered by REST backfill | 7,200 |
| Exchange → producer latency | p50 **1 ms**, p95 37 s |
| Trade → gold candle latency | p50 80.7 s, p95 921.5 s |
| Micro-batch duration, p50 | 7.4–8.0 s per query (candles 15.2 s) |
| Peak ingest rate | 3,994 events/s (catch-up after a reconnect) |
| Late rows dropped by watermark | 0 |
| Max Kafka consumer lag | 0 offsets |

**What the run taught us**
- **Sleep = reconnect storm.** Each sleep closed the WebSocket. The producer reconnected
  25 times on its own and never crashed. But it backfilled only the latest 100 trades
  per product, so longer gaps were lost *without being counted*. **Fixed:** the backfill
  now pages back through Coinbase's REST history (`after` cursor) to the last trade it saw,
  and any remainder is counted in `missing_trades`.
- **Clock drift caught by the quality rules.** After waking, the Docker VM clock lagged
  real time by more than 5 minutes. Fresh trades therefore looked like they came "from the
  future" relative to `received_at`, and Spark quarantined 733 of them under
  `future_timestamp` instead of writing bad latency values into silver. The rule did its job.
  The fix is operational: keep the host awake, or let the clock resync.
- The p95 latencies and the peak rate come from the catch-up after each wake-up. Run 2
  measures steady state.
- Note: Run 1 was stopped by halting the producer and Spark at the same time, and the first
  version of the report counted trades still in flight between bronze and silver as
  duplicates. So 63 is an upper bound. The report now counts true duplicates separately,
  and the stop procedure (`make report`) lets Spark drain for 60 s first.

### Run 2: 55-minute steady-state run (27 Nov 2026, laptop kept awake)

Same laptop (8 GB MacBook Air, Docker limited to 5 GB), kept awake with `caffeinate`, from
18:47 to 19:43 UTC. Before measuring, the producer was stopped and Spark was given 60 s to drain.

| Metric | Value |
|---|---|
| Trades ingested (bronze) | **42,870** |
| Trades in silver (valid, de-duplicated) | **42,869** |
| Quarantined / producer DLQ | **0 / 0** |
| Duplicates removed (`trade_id`) | 1 |
| Late rows dropped by watermark | 0 |
| 1-minute candles (gold) | 171 (57 minutes × 3 products) |
| Large-trade alerts | 11 |
| Trades by product | BTC-USD 29,009 · ETH-USD 5,956 · SOL-USD 7,904 |
| USD volume processed | BTC-USD $31.06M · ETH-USD $4.96M · SOL-USD $2.17M |
| Throughput | avg **12.9 events/s**, peak 471 events/s |
| Producer: delivered to Kafka / failed | 42,870 / 0 |
| WebSocket reconnects | 1 (the network was switched from Wi-Fi to Ethernet during the run) |
| Trades recovered by REST backfill / unrecoverable | 467 / **0** |
| **Trade → gold candle latency** | **p50 25.0 s, p95 58.4 s** |
| Exchange → producer latency | p50 −11 ms, p95 117 ms (see note) |
| Micro-batch duration, p50 / p95 | bronze 6.7 / 12.8 s · silver 7.1 / 13.4 s · candles 10.1 / 26.8 s |
| Max Kafka consumer lag | 0 offsets |

Notes
- **Where the 25 s goes.** A trade passes three streaming hops (bronze → silver → gold),
  each on a 10 s trigger, and each micro-batch takes about 7–10 s on two laptop cores.
  A shorter trigger or merging hops would lower it, at the cost of more small files and
  CPU. That's the trade-off a 1-minute-candle dashboard can afford.
- **Negative exchange → producer latency** means the Docker clock and Coinbase's clock
  differ by a few milliseconds. Real network latency is below what this measurement can
  resolve, so treat it as "about 0–120 ms".
- **End-to-end reconciliation.** The producer delivered 42,870 trades and bronze holds
  42,870. Silver has 42,869 because 1 duplicate was removed, matching the producer's
  `out_of_order: 1`. Across the network switch the paging REST backfill recovered 467
  trades with 0 unrecoverable, so no trade was lost from the exchange to the lake.
### Run 3: 82-minute run on Azure (2 Dec 2026, East US)

Producer and Spark ran in Azure Container Instances (0.5 vCPU / 0.5 GB and 1.5 vCPU / 3 GB),
reading from and writing to Event Hubs (Standard, 1 throughput unit, 3 partitions) and Delta
tables in ADLS Gen2, with a 15 s trigger. Run from 07:55 to 09:17 UTC, then the container group was
stopped and the report was computed from the Delta tables in ADLS.

![Dashboard reading the Azure lake](docs/images/azure-dashboard.png)

| Metric | Value |
|---|---|
| Trades ingested (bronze) | **78,695** |
| Trades in silver (valid, de-duplicated) | **78,567** |
| Duplicates removed (`trade_id`) | 128 |
| Quarantined / producer DLQ | **0 / 0** |
| Late rows dropped by watermark | 0 |
| 1-minute candles (gold) | 246 (82 minutes × 3 products) |
| Large-trade alerts | 18 |
| Trades by product | BTC-USD 60,796 · ETH-USD 10,718 · SOL-USD 7,053 |
| USD volume processed | BTC-USD $29.08M · ETH-USD $13.13M · SOL-USD $4.05M (total $46.25M) |
| Throughput | avg **15.95 events/s**, peak 333 events/s |
| Trades recovered by REST backfill | 11 |
| **Trade → gold candle latency** | **p50 55.4 s, p95 89.9 s** |
| Exchange → producer latency | p50 17 ms, p95 12.9 s (see note) |
| Micro-batch duration, p50 / p95 | bronze 12.1 / 26.2 s · silver 13.6 / 25.1 s · candles 31.3 / 60.7 s |
| Max Kafka consumer lag | 0 offsets |
| Producer stats at 08:27 UTC (32 min in) | 45,175 trades sent, 0 DLQ, 0 gaps, 0 missing, 0 reconnects |
| Event Hubs (portal, 1-hour view) | 0 server errors; all 16.86k incoming requests successful |

Notes
- **Reconciliation.** Bronze − silver = 78,695 − 78,567 = 128, exactly the number of
  duplicate `trade_id`s, and 0 rows were quarantined. Every valid trade that reached bronze
  is in silver.
- **Why latency is about 2× the laptop.** Spark had 1.5 vCPU (the laptop run had two full
  cores) and every micro-batch writes to remote ADLS storage instead of a local disk.
  Micro-batches took 12–14 s for bronze and silver and 31 s for candles at p50, which is close
  to or above the 15 s trigger, and Spark logged "falling behind" warnings. More vCPU, or
  fewer hops, would bring this down.
- **Exchange → producer p95 of 12.9 s** is measured but not yet explained. The p50 is 17 ms,
  and the 11 backfilled trades are too few to move the p95 on their own. It's on the
  next-steps list.

![Event Hubs metrics](docs/images/azure-eventhubs.png)
<!-- RESULTS:END -->

## Screenshots

| | |
|---|---|
| Dashboard: candles and KPIs | `docs/images/dashboard.png` |
| Pipeline health panel | `docs/images/pipeline-health.png` |
| Spark UI, Structured Streaming tab | `docs/images/spark-streaming-ui.png` |
| Azure resource group | `docs/images/azure-resources.png` |
| Azure Data Lake (ADLS Gen2) medallion folders | `docs/images/azure-datalake.png` |
| Event Hubs metrics | `docs/images/azure-eventhubs.png` |
| ACI container logs | `docs/images/aci-logs.png` |
| Dashboard reading the Azure lake | `docs/images/azure-dashboard.png` |

---

## Project structure

```
producer/      Coinbase WebSocket -> Kafka (validation, DLQ, reconnect, backfill)
spark/         Spark Structured Streaming jobs, metrics listener, report tool
dashboard/     Streamlit app (reads Delta with delta-rs)
azure/         Terraform: Event Hubs, ADLS Gen2, Container Instances
scripts/       Azure deploy / destroy / helper scripts (run in Cloud Shell)
tests/         pytest suite + a small synthetic replay file
```

## Possible next steps

- Managed identity instead of a storage key for Spark on Azure.
- Find the cause of the 12.9 s exchange → producer p95 in the Azure run.
- Schema Registry (Avro/Protobuf) instead of JSON envelopes.
- Scheduled `OPTIMIZE` / `VACUUM` job for the small files that streaming creates
  (`make optimize` does it manually).
