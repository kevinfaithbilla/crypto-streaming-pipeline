"""Live dashboard for the crypto streaming pipeline (reads the Delta Lake gold tables).

    streamlit run app.py
"""

from __future__ import annotations

import os
from datetime import UTC, datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from lake import Lake, recent

st.set_page_config(page_title="Crypto Streaming Pipeline", page_icon="📈", layout="wide")

LAKE = Lake.from_env()
PRODUCTS = [p.strip() for p in os.getenv("PRODUCTS", "BTC-USD,ETH-USD,SOL-USD").split(",")]
REFRESH_S = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5"))


@st.cache_data(ttl=REFRESH_S, show_spinner=False)
def _load(root: str, name: str) -> pd.DataFrame:
    return LAKE.read(name)


@st.cache_data(ttl=REFRESH_S, show_spinner=False)
def _count(root: str, name: str) -> int:
    return LAKE.count(name)


def load(name: str) -> pd.DataFrame:
    return _load(LAKE.root, name)  # cache key includes the lake location


def count(name: str) -> int:
    return _count(LAKE.root, name)


def fmt_age(seconds: float | None) -> str:
    if seconds is None or pd.isna(seconds):
        return "n/a"
    return f"{seconds:,.0f} s" if seconds < 120 else f"{seconds / 60:,.1f} min"


def candle_chart(c: pd.DataFrame, product: str) -> go.Figure:
    fig = make_subplots(rows=3, cols=1, shared_xaxes=True, vertical_spacing=0.03,
                        row_heights=[0.6, 0.2, 0.2])
    fig.add_trace(go.Candlestick(x=c.window_start, open=c.open, high=c.high, low=c.low,
                                 close=c.close, name=product), row=1, col=1)
    fig.add_trace(go.Scatter(x=c.window_start, y=c.vwap, name="VWAP", mode="lines",
                             line={"width": 1.5, "dash": "dot"}), row=1, col=1)
    fig.add_trace(go.Bar(x=c.window_start, y=c.buy_volume, name="Taker buy volume",
                         marker_color="#26a69a"), row=2, col=1)
    fig.add_trace(go.Bar(x=c.window_start, y=-c.sell_volume, name="Taker sell volume",
                         marker_color="#ef5350"), row=2, col=1)
    fig.add_trace(go.Bar(x=c.window_start, y=c.trade_count, name="Trades / min",
                         marker_color="#7e57c2"), row=3, col=1)
    fig.update_layout(height=620, margin={"l": 10, "r": 10, "t": 30, "b": 10},
                      xaxis_rangeslider_visible=False, barmode="relative",
                      legend={"orientation": "h", "y": 1.04})
    fig.update_yaxes(title_text="USD", row=1, col=1)
    fig.update_yaxes(title_text="Volume", row=2, col=1)
    fig.update_yaxes(title_text="Trades", row=3, col=1)
    return fig


def line_chart(df: pd.DataFrame, y: str, title: str) -> go.Figure:
    fig = go.Figure()
    for name, part in df.sort_values("recorded_at").groupby("query_name"):
        fig.add_trace(go.Scatter(x=part.recorded_at, y=part[y], name=name, mode="lines"))
    fig.update_layout(title=title, height=280, margin={"l": 10, "r": 10, "t": 40, "b": 10},
                      legend={"orientation": "h"})
    return fig


with st.sidebar:
    st.header("Settings")
    product = st.selectbox("Product", PRODUCTS)
    minutes = st.select_slider("Look-back", options=[15, 30, 60, 120, 240, 720], value=60,
                               format_func=lambda m: f"{m} min")
    st.caption(f"Lake: `{LAKE.root}`  \nAuto-refresh every {REFRESH_S} s. Times in UTC.")
    st.caption("Market data from the public Coinbase Exchange feed. Read-only: no trading.")


@st.fragment(run_every=REFRESH_S)
def live() -> None:
    now = datetime.now(UTC)
    candles = load("gold/candles_1m")
    metrics = load("_ops/pipeline_metrics")
    alerts = load("gold/large_trades")

    st.title("Real-Time Crypto Market Data Pipeline")
    if candles.empty:
        st.info("Waiting for the first gold candles... (the pipeline needs about a minute "
                "after start-up). Check `docker compose logs -f spark`.")
        return

    candles = candles.sort_values("window_start")
    latest = candles.groupby("product_id").tail(1).set_index("product_id")

    # ---- prices
    cols = st.columns(len(PRODUCTS))
    for col, p in zip(cols, PRODUCTS, strict=False):
        if p in latest.index:
            row = latest.loc[p]
            prev = candles[candles.product_id == p].tail(2)
            delta = (row.close - prev.iloc[0].close) if len(prev) == 2 else None
            col.metric(p, f"${row.close:,.2f}",
                       f"{delta:+,.2f} vs prev. min" if delta is not None else None)
        else:
            col.metric(p, "no data")

    # ---- pipeline health KPIs
    last_trade = pd.to_datetime(candles.last_trade_time, utc=True).max()
    freshness = (now - last_trade).total_seconds()
    m = recent(metrics, "recorded_at", 5, now)
    bronze = m[m.query_name == "bronze_trades"] if not m.empty else m
    eps = bronze.input_rows_per_second.mean() if not bronze.empty else None
    lag = m.kafka_max_offsets_behind.max() if not m.empty else None
    dropped = (int(metrics[metrics.query_name == "silver_trades"]
                   .rows_dropped_by_watermark.sum()) if not metrics.empty else 0)
    k = st.columns(6)
    k[0].metric("Events / sec (5 min avg)", f"{eps:,.1f}" if eps is not None else "n/a")
    k[1].metric("Data freshness", fmt_age(freshness),
                help="Now minus the newest trade time in the gold layer.")
    k[2].metric("Consumer lag (offsets)",
                "n/a" if lag is None or pd.isna(lag) else f"{int(lag):,}")
    k[3].metric("Late trades dropped", f"{dropped:,}", help="Older than the watermark.")
    k[4].metric("DLQ messages", f"{count('bronze/dlq'):,}", help="Rejected by the producer.")
    k[5].metric("Quarantined", f"{count('quarantine/trades'):,}",
                help="Failed Spark quality rules.")

    # ---- candles
    c = recent(candles[candles.product_id == product], "window_start", minutes, now)
    left, right = st.columns([3, 1])
    with left:
        st.subheader(f"{product}: 1-minute candles")
        st.plotly_chart(candle_chart(c, product))
    with right:
        st.subheader("Last minute")
        if not c.empty:
            r = c.iloc[-1]
            st.metric("VWAP", f"${r.vwap:,.2f}")
            st.metric("Trades", f"{int(r.trade_count):,}")
            st.metric("Volume", f"{r.volume:,.4f}")
            st.metric("Buy / sell ratio",
                      f"{(r.buy_volume / r.sell_volume):.2f}" if r.sell_volume else "n/a")
            st.metric("Trade -> gold latency",
                      fmt_age((pd.to_datetime(r.processed_at, utc=True)
                               - pd.to_datetime(r.last_trade_time, utc=True)).total_seconds()))

    # ---- alerts
    st.subheader("Large-trade alerts")
    if alerts.empty:
        st.caption("No trade above the alert thresholds yet.")
    else:
        a = alerts.sort_values("trade_time", ascending=False).head(25)
        st.dataframe(
            a[["trade_time", "product_id", "taker_side", "price", "size", "notional_usd",
               "threshold_usd"]],
            hide_index=True, width="stretch",
            column_config={"notional_usd": st.column_config.NumberColumn("USD value",
                                                                         format="$%.0f"),
                           "price": st.column_config.NumberColumn(format="$%.2f")})

    # ---- health charts
    st.subheader("Pipeline health")
    if metrics.empty:
        st.caption("No metrics yet.")
        return
    hm = recent(metrics, "recorded_at", minutes, now)
    active = hm[hm.num_input_rows > 0]
    h = st.columns(3)
    h[0].plotly_chart(line_chart(active, "processed_rows_per_second", "Rows / sec by query"))
    h[1].plotly_chart(line_chart(active, "batch_duration_ms", "Micro-batch duration (ms)"))
    lag_df = hm.dropna(subset=["kafka_max_offsets_behind"])
    h[2].plotly_chart(line_chart(lag_df, "kafka_max_offsets_behind",
                                 "Consumer lag (offsets behind)"))


live()
