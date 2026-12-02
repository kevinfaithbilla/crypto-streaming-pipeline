# Run 3 (Azure) raw report output

Measured on 2026-12-02 with `python -m streaming.tools report`.

| Metric | Value |
|---|---|
| bronze trades | 78695 |
| dlq messages | 0 |
| silver trades | 78567 |
| quarantined | 0 |
| candles | 246 |
| large trade alerts | 18 |
| run start | 2026-12-02 07:55:14.388000 |
| run end | 2026-12-02 09:17:29.757000 |
| run minutes | 82.3 |
| active minutes | 83 |
| avg events per sec | 15.95 |
| avg events per sec active | 15.8 |
| p50 events per active sec | 8 |
| peak events per sec | 333 |
| duplicates removed | 128 |
| exchange to producer latency ms p50 | 17 |
| exchange to producer latency ms p95 | 12854 |
| per product | BTC-USD: {'trades': 60796, 'usd_volume': 29079115.85}<br>ETH-USD: {'trades': 10718, 'usd_volume': 13126945.66}<br>SOL-USD: {'trades': 7053, 'usd_volume': 4045755.79} |
| backfilled trades | 11 |
| trade to gold latency s p50 | 55.4 |
| trade to gold latency s p95 | 89.9 |
| late rows dropped by watermark | 0 |
| max consumer lag offsets | 0 |
| batch duration ms | bronze_trades: {'p50': 12078, 'p95': 26199}<br>gold_candles_1m: {'p50': 31323, 'p95': 60699}<br>gold_large_trades: {'p50': 12720, 'p95': 27220}<br>silver_quarantine: {'p50': 12846, 'p95': 27586}<br>silver_trades: {'p50': 13596, 'p95': 25073} |
