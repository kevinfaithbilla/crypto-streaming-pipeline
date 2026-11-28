from __future__ import annotations

import asyncio
import json
from datetime import UTC
from decimal import Decimal

import pytest
import websockets

from crypto_producer.feed import Backfiller, backoff_delay, run_feed, subscribe_message
from crypto_producer.kafka_io import eventhubs_bootstrap, producer_config
from crypto_producer.router import TradeRouter
from crypto_producer.schema import Rejected, parse_message, validate_trade
from samples import BASE_TIME, SUBSCRIPTIONS, frames, heartbeat, match

PRODUCTS = {"BTC-USD", "ETH-USD", "SOL-USD"}
EH = ("Endpoint=sb://crypto-ns.servicebus.windows.net/;SharedAccessKeyName=producer-send;"
      "SharedAccessKey=abc+/=")


class FakeSink:
    def __init__(self):
        self.messages: list[tuple[str, str, dict]] = []

    def send(self, topic, key, value):
        self.messages.append((topic, key, value))

    def poll(self):
        pass

    def flush(self, timeout=30):
        return 0

    def topic(self, name):
        return [m for m in self.messages if m[0] == name]


def make_router(sink=None):
    return TradeRouter(sink or FakeSink(), "trades", "dlq", PRODUCTS,
                       clock=lambda: BASE_TIME)


# ------------------------------------------------------------------ schema
def test_valid_match_is_typed():
    t = validate_trade(match(1, "90000.12", "0.5", "sell"), PRODUCTS)
    assert t.price == Decimal("90000.12") and t.size == Decimal("0.5")
    assert t.time.tzinfo == UTC and t.taker_side == "buy"


@pytest.mark.parametrize("override, reason", [
    ({"price": "-1"}, "schema: price"),
    ({"price": "abc"}, "schema: price"),
    ({"size": "0"}, "schema: size"),
    ({"side": "long"}, "schema: side"),
    ({"trade_id": None}, "schema: trade_id"),
    ({"time": "2026-11-27T14:00:00"}, "schema: time"),  # no time zone
    ({"product_id": "DOGE-USD"}, "schema: product_id: not_subscribed"),
])
def test_invalid_trades_are_rejected_with_reason(override, reason):
    with pytest.raises(Rejected) as err:
        validate_trade({**match(1, "1", "1"), **override}, PRODUCTS)
    assert err.value.reason.startswith(reason)
    assert json.loads(err.value.raw)  # raw message kept for the DLQ


def test_non_json_frames_are_rejected():
    for raw in ("{oops", "[1,2]", b"\xff\xfe"):
        with pytest.raises(Rejected):
            parse_message(raw)


# ------------------------------------------------------------------ router
def test_router_routes_trades_and_dead_letters():
    sink = FakeSink()
    router = make_router(sink)
    results = [router.handle_frame(f) for f in frames()]
    assert results.count("trade") == 33  # 1 last_match + 30 BTC + 2 ETH
    assert results.count("dlq") == 3
    dlq = sink.topic("dlq")
    assert {m[2]["error"].split(":")[0] for m in dlq} == {"invalid_json", "schema"}
    trade = sink.topic("trades")[1][2]
    assert trade["source"] == "ws" and trade["trade"]["trade_id"] == 101
    assert trade["received_at"].startswith("2026-11-27T14:00:00")
    assert sink.topic("trades")[1][1] == "BTC-USD"  # key = product -> per-product ordering


def test_router_detects_gaps_and_duplicates():
    gaps = []
    router = make_router()
    router.on_gap = lambda p, last, new: gaps.append((p, last, new))
    for tid in (1, 2, 5, 5, 3, 6):
        router.handle_frame(json.dumps(match(tid, "1", "1")))
    assert router.stats.gaps == 1 and router.stats.missing_trades == 2
    assert router.stats.out_of_order == 2
    assert gaps == [("BTC-USD", 2, 5)]
    assert router.last_trade_id["BTC-USD"] == 6


def test_heartbeat_far_ahead_triggers_gap():
    gaps = []
    router = make_router()
    router.on_gap = lambda p, last, new: gaps.append(p)
    router.handle_frame(json.dumps(match(10, "1", "1")))
    router.handle_frame(json.dumps(heartbeat("BTC-USD", 11)))
    router.handle_frame(json.dumps(heartbeat("BTC-USD", 500)))
    assert gaps == ["BTC-USD"]


def test_backoff_grows_and_is_capped():
    assert backoff_delay(0, rand=lambda: 0) == 0.5
    assert backoff_delay(3, rand=lambda: 1) == 8
    assert backoff_delay(20, rand=lambda: 1) == 60


def test_producer_config():
    local = producer_config({"KAFKA_BOOTSTRAP_SERVERS": "redpanda:9092"})
    assert local["enable.idempotence"] is True
    eh = producer_config({"EVENTHUBS_CONNECTION_STRING": EH})
    assert eh["bootstrap.servers"] == "crypto-ns.servicebus.windows.net:9093"
    assert eh["sasl.username"] == "$ConnectionString"
    with pytest.raises(ValueError):
        eventhubs_bootstrap("nope")


# ------------------------------------------------------------------ websocket (real, local)
def rest_trade(t):
    return {"trade_id": t, "price": "90000", "size": "0.1", "side": "buy",
            "time": "2026-11-27T14:00:30.000000Z"}


class FakeRest(Backfiller):
    def fetch(self, product, limit=1000, after=None):
        return [rest_trade(t) for t in (5, 4, 3)], "3"


class PagedRest(Backfiller):
    """Newest-first pages of 3 trades over ids 1..10, like the real API."""

    calls: list

    def fetch(self, product, limit=1000, after=None):
        self.calls.append(after)
        top = 10 if after is None else int(after) - 1
        ids = [i for i in range(top, top - 3, -1) if i >= 1]
        return [rest_trade(i) for i in ids], str(min(ids)) if ids else None


def test_backfill_pages_back_to_last_seen_trade():
    rest = PagedRest(make_router(), min_interval_s=0, page_size=3)
    rest.calls = []
    frames, unrecovered = rest.missing_trades("BTC-USD", after_trade_id=2)
    assert [json.loads(f)["trade_id"] for f in frames] == list(range(3, 11))
    assert unrecovered == 0 and rest.calls == [None, "8", "5"]


def test_backfill_counts_what_it_cannot_recover():
    rest = PagedRest(make_router(), min_interval_s=0, page_size=3, max_pages=1)
    rest.calls = []
    frames, unrecovered = rest.missing_trades("BTC-USD", after_trade_id=2)
    assert len(frames) == 3 and unrecovered == 5  # ids 3..7 lost, and counted


def test_feed_reconnects_and_backfills():
    """Real websocket server on localhost: first connection drops after 2 trades,
    the client reconnects with backoff and backfills the missed trades over REST."""
    connections = []

    async def server_handler(ws):
        sub = json.loads(await ws.recv())
        connections.append(sub)
        await ws.send(json.dumps(SUBSCRIPTIONS))
        if len(connections) == 1:
            for tid in (1, 2):
                await ws.send(json.dumps(match(tid, "90000", "0.1")))
            await ws.close()  # simulate a dropped connection
        else:
            await ws.send(json.dumps(match(6, "90001", "0.1")))
            await asyncio.sleep(0.2)
            stop.set()
            await asyncio.sleep(1)

    async def scenario():
        async with websockets.serve(server_handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            await run_feed(router, ["BTC-USD"], stop, url=f"ws://127.0.0.1:{port}",
                           backfiller=FakeRest(router, min_interval_s=0), idle_timeout_s=5)

    sink = FakeSink()
    router = make_router(sink)
    stop = asyncio.Event()
    asyncio.run(asyncio.wait_for(scenario(), timeout=30))

    assert connections[0] == subscribe_message(["BTC-USD"])
    assert len(connections) == 2 and router.stats.reconnects == 1
    ids = [m[2]["trade"]["trade_id"] for m in sink.topic("trades")]
    assert ids == [1, 2, 3, 4, 5, 6]  # nothing lost
    assert router.stats.backfilled == 3 and router.stats.gaps == 0
    sources = [m[2]["source"] for m in sink.topic("trades")]
    assert sources.count("rest_backfill") == 3
