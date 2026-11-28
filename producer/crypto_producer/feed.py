"""Coinbase Exchange public WebSocket client with reconnect + REST backfill."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import time
from collections.abc import Callable

import requests
import websockets

from .router import TradeRouter

log = logging.getLogger(__name__)

WS_URL = "wss://ws-feed.exchange.coinbase.com"
REST_URL = "https://api.exchange.coinbase.com"
USER_AGENT = "crypto-streaming-pipeline/1.0 (portfolio project; market data only)"


def subscribe_message(products: list[str]) -> dict:
    return {"type": "subscribe", "product_ids": products, "channels": ["matches", "heartbeat"]}


def backoff_delay(attempt: int, base: float = 1.0, cap: float = 60.0,
                  rand: Callable[[], float] = random.random) -> float:
    """Exponential backoff with 'equal jitter': 1s, 2s, 4s ... capped at `cap`."""
    exp = min(cap, base * (2 ** attempt))
    return exp / 2 + rand() * exp / 2


class Backfiller:
    """After a disconnect or a detected gap, page back through the public REST
    trade history until we reach the last trade we saw, and publish what we
    missed. Overlap is fine: Spark de-duplicates by trade_id.

    Coinbase pages are newest-first; the `after` cursor (CB-AFTER header)
    returns the next *older* page. Anything still missing after `max_pages`
    is counted in stats.missing_trades, so data loss is never silent."""

    def __init__(self, router: TradeRouter, rest_url: str = REST_URL,
                 min_interval_s: float = 30.0, page_size: int = 1000, max_pages: int = 20,
                 session: requests.Session | None = None):
        self.router = router
        self.rest_url = rest_url
        self.min_interval_s = min_interval_s
        self.page_size = page_size
        self.max_pages = max_pages
        self.session = session or requests.Session()
        self.session.headers["User-Agent"] = USER_AGENT
        self._last_run: dict[str, float] = {}

    def fetch(self, product: str, limit: int = 1000,
              after: str | None = None) -> tuple[list[dict], str | None]:
        """One page of trades (newest first) and the cursor for the next older page."""
        params: dict[str, object] = {"limit": limit}
        if after:
            params["after"] = after
        resp = self.session.get(f"{self.rest_url}/products/{product}/trades",
                                params=params, timeout=10)
        resp.raise_for_status()
        return resp.json(), resp.headers.get("CB-AFTER")

    def missing_trades(self, product: str, after_trade_id: int) -> tuple[list[str], int]:
        """Blocking HTTP calls (run in a thread). Returns (frames to route, unrecovered)."""
        now = time.monotonic()
        if now - self._last_run.get(product, -1e9) < self.min_interval_s:
            return [], 0  # rate limit: one backfill per product per interval
        self._last_run[product] = now

        found: dict[int, dict] = {}
        cursor: str | None = None
        oldest: int | None = None
        newest: int | None = None
        for _ in range(self.max_pages):
            try:
                page, next_cursor = self.fetch(product, self.page_size, cursor)
            except (requests.RequestException, ValueError) as exc:
                log.warning("backfill %s failed: %s", product, exc)
                break
            ids = [t["trade_id"] for t in page if isinstance(t, dict) and "trade_id" in t]
            if not ids:
                break
            newest = max(ids) if newest is None else max(newest, max(ids))
            oldest = min(ids) if oldest is None else min(oldest, min(ids))
            for t in page:
                if isinstance(t, dict) and t.get("trade_id", 0) > after_trade_id:
                    found[t["trade_id"]] = t
            if oldest <= after_trade_id + 1:
                break  # reached the last trade we already had
            cursor = next_cursor or str(oldest)

        unrecovered = 0
        if oldest is not None and oldest > after_trade_id + 1:
            unrecovered = oldest - after_trade_id - 1
        frames = [json.dumps({**t, "type": "rest_trade", "product_id": product})
                  for _, t in sorted(found.items())]
        log.info("backfill %s: %d trades recovered after %d, %d unrecoverable",
                 product, len(frames), after_trade_id, unrecovered)
        return frames, unrecovered

    async def run(self, product: str, after_trade_id: int) -> int:
        frames, unrecovered = await asyncio.to_thread(self.missing_trades, product,
                                                      after_trade_id)
        self.router.stats.missing_trades += unrecovered
        return sum(self.router.handle_frame(f, source="rest_backfill") == "trade"
                   for f in frames)


async def run_feed(router: TradeRouter, products: list[str], stop: asyncio.Event,
                   url: str = WS_URL, backfiller: Backfiller | None = None,
                   idle_timeout_s: float = 30.0, stats_every_s: float = 30.0) -> None:
    attempt = 0
    connected_before = False
    pending_gaps: list[tuple[str, int]] = []
    router.on_gap = lambda product, last, _new: pending_gaps.append((product, last))
    last_stats = time.monotonic()
    while not stop.is_set():
        try:
            async with websockets.connect(url, open_timeout=15, ping_interval=20,
                                          ping_timeout=20, max_size=2**20,
                                          user_agent_header=USER_AGENT) as ws:
                await ws.send(json.dumps(subscribe_message(products)))
                log.info("connected to %s, subscribed to %s", url, products)
                if connected_before:
                    router.stats.reconnects += 1
                    if backfiller:  # recover trades missed while disconnected
                        for p in products:
                            last = router.last_trade_id.get(p)
                            if last is not None:
                                await backfiller.run(p, last)
                connected_before = True
                attempt = 0
                while not stop.is_set():
                    # Heartbeats arrive every second; silence means a dead connection.
                    frame = await asyncio.wait_for(ws.recv(), timeout=idle_timeout_s)
                    if router.handle_frame(frame) == "error":
                        raise ConnectionError("coinbase sent an error message")
                    while backfiller and pending_gaps:  # gaps found by the router
                        product, after = pending_gaps.pop()
                        await backfiller.run(product, after)
                    if time.monotonic() - last_stats >= stats_every_s:
                        log.info("stats %s", router.stats.as_dict())
                        last_stats = time.monotonic()
        except asyncio.CancelledError:
            raise
        except (TimeoutError, OSError, ConnectionError,
                websockets.exceptions.WebSocketException) as exc:
            if stop.is_set():
                break
            delay = backoff_delay(attempt)
            attempt += 1
            log.warning("websocket problem (%s: %s); reconnecting in %.1fs",
                        type(exc).__name__, exc, delay)
            with contextlib.suppress(TimeoutError):  # sleep, but wake up on stop
                await asyncio.wait_for(stop.wait(), timeout=delay)
