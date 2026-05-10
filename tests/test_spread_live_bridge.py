import asyncio
from types import SimpleNamespace

import pytest

from core.spread_live_bridge import SpreadLiveBridge


class _FakeExchange:
    def __init__(self, name: str):
        self.name = name
        self.orderbook_callbacks = {}
        self.trade_callbacks = {}
        self.orderbook_disconnect_callbacks = {}
        self.trade_disconnect_callbacks = {}
        self.orderbook_connects = []
        self.trade_connects = []
        self.orderbook_disconnects = []
        self.trade_disconnects = []
        self.fail_trade_connect = False
        self.trade_connect_delay = 0.0

    async def connect_orderbook(self, symbol: str, callback, on_disconnect=None):
        self.orderbook_callbacks[symbol] = callback
        self.orderbook_disconnect_callbacks[symbol] = on_disconnect
        self.orderbook_connects.append(symbol)

    async def disconnect_orderbook(self, symbol: str):
        self.orderbook_callbacks.pop(symbol, None)
        self.orderbook_disconnects.append(symbol)

    async def connect_market_trades(self, symbol: str, callback, on_disconnect=None):
        if self.trade_connect_delay:
            await asyncio.sleep(self.trade_connect_delay)
        if self.fail_trade_connect:
            raise TimeoutError(f"{self.name} trade connect failed")
        self.trade_callbacks[symbol] = callback
        self.trade_disconnect_callbacks[symbol] = on_disconnect
        self.trade_connects.append(symbol)

    async def disconnect_market_trades(self, symbol: str):
        self.trade_callbacks.pop(symbol, None)
        self.trade_disconnects.append(symbol)

    async def emit_orderbook(self, symbol: str, *, bid: float, ask: float, timestamp_ms: int):
        callback = self.orderbook_callbacks[symbol]
        await callback(SimpleNamespace(
            best_bid=bid,
            best_ask=ask,
            timestamp=timestamp_ms,
        ))

    async def emit_trade(self, symbol: str, *, price: float, timestamp_ms: int, side: str = "Buy"):
        callback = self.trade_callbacks[symbol]
        await callback({
            "symbol": symbol,
            "price": price,
            "timestamp": timestamp_ms,
            "side": side,
        })

    async def emit_stream_drop(self, symbol: str, *, stream: str):
        if stream == "orderbook":
            callback = self.orderbook_disconnect_callbacks[symbol]
        else:
            callback = self.trade_disconnect_callbacks[symbol]
        if callback:
            await callback()


@pytest.mark.asyncio
async def test_live_bridge_connects_selected_symbol_and_emits_best_executable_spread():
    published = []
    binance = _FakeExchange("binance")
    bybit = _FakeExchange("bybit")

    bridge = SpreadLiveBridge(
        binance_adapter=binance,
        bybit_adapter=bybit,
        publish_callback=published.append,
        throttle_ms=0,
        stale_after_ms=1000,
        now_provider=lambda: 1_700_000_000_500,
    )

    await bridge.connect("RAVEUSDT")
    await asyncio.sleep(0)

    assert binance.orderbook_connects == ["RAVEUSDT"]
    assert bybit.orderbook_connects == ["RAVEUSDT"]
    assert binance.trade_connects == ["RAVEUSDT"]
    assert bybit.trade_connects == ["RAVEUSDT"]

    await binance.emit_orderbook("RAVEUSDT", bid=10.0, ask=10.1, timestamp_ms=1_700_000_000_000)
    await bybit.emit_orderbook("RAVEUSDT", bid=10.6, ask=10.7, timestamp_ms=1_700_000_000_010)
    await binance.emit_trade("RAVEUSDT", price=10.2, timestamp_ms=1_700_000_000_020)
    await bybit.emit_trade("RAVEUSDT", price=10.5, timestamp_ms=1_700_000_000_030)

    payload = published[-1]

    assert payload["canonical_symbol"] == "RAVEUSDT"
    assert payload["connection_state"] == "Connected"
    assert payload["is_valid"] is True
    assert payload["trade_action"] == "SELL_SPREAD"
    assert payload["display_spread_pct"] > 0
    assert payload["exec_long_binance_short_bybit_pct"] == payload["display_spread_pct"]
    assert payload["exec_long_bybit_short_binance_pct"] < 0
    assert payload["raw_spread_pct"] > 0


@pytest.mark.asyncio
async def test_live_bridge_marks_state_stale_after_quote_timeout():
    published = []
    current_ms = 1_700_000_000_500
    binance = _FakeExchange("binance")
    bybit = _FakeExchange("bybit")

    bridge = SpreadLiveBridge(
        binance_adapter=binance,
        bybit_adapter=bybit,
        publish_callback=published.append,
        throttle_ms=0,
        stale_after_ms=1000,
        now_provider=lambda: current_ms,
    )

    await bridge.connect("RAVEUSDT")
    await asyncio.sleep(0)
    await binance.emit_orderbook("RAVEUSDT", bid=10.0, ask=10.1, timestamp_ms=1_700_000_000_000)
    await bybit.emit_orderbook("RAVEUSDT", bid=10.6, ask=10.7, timestamp_ms=1_700_000_000_010)
    await binance.emit_trade("RAVEUSDT", price=10.2, timestamp_ms=1_700_000_000_020)
    await bybit.emit_trade("RAVEUSDT", price=10.5, timestamp_ms=1_700_000_000_030)

    current_ms = 1_700_000_001_600
    await bridge.refresh_state()

    payload = published[-1]
    assert payload["connection_state"] == "Stale"
    assert payload["is_valid"] is False
    assert payload["is_stale"] is True


@pytest.mark.asyncio
async def test_live_bridge_disconnect_stops_selected_symbol_subscriptions():
    published = []
    binance = _FakeExchange("binance")
    bybit = _FakeExchange("bybit")

    bridge = SpreadLiveBridge(
        binance_adapter=binance,
        bybit_adapter=bybit,
        publish_callback=published.append,
        throttle_ms=0,
        stale_after_ms=1000,
        now_provider=lambda: 1_700_000_000_500,
    )

    await bridge.connect("RAVEUSDT")
    await bridge.disconnect()

    assert binance.orderbook_disconnects == ["RAVEUSDT"]
    assert bybit.orderbook_disconnects == ["RAVEUSDT"]
    assert binance.trade_disconnects == ["RAVEUSDT"]
    assert bybit.trade_disconnects == ["RAVEUSDT"]
    assert bridge.connection_state == "Disconnected"
    assert bridge.canonical_symbol is None


@pytest.mark.asyncio
async def test_live_bridge_reconnects_after_unexpected_stream_drop():
    published = []
    binance = _FakeExchange("binance")
    bybit = _FakeExchange("bybit")

    async def _sleep(_seconds: float):
        await asyncio.sleep(0)

    bridge = SpreadLiveBridge(
        binance_adapter=binance,
        bybit_adapter=bybit,
        publish_callback=published.append,
        throttle_ms=0,
        stale_after_ms=1000,
        reconnect_backoff_seconds=(0,),
        now_provider=lambda: 1_700_000_000_500,
        sleep_func=_sleep,
    )

    await bridge.connect("RAVEUSDT")
    await binance.emit_stream_drop("RAVEUSDT", stream="orderbook")
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    assert any(payload["connection_state"] == "Reconnecting" for payload in published)
    assert binance.orderbook_connects == ["RAVEUSDT", "RAVEUSDT"]
    assert bybit.orderbook_connects == ["RAVEUSDT", "RAVEUSDT"]


@pytest.mark.asyncio
async def test_live_bridge_does_not_fail_when_trade_stream_is_unavailable():
    published = []
    binance = _FakeExchange("binance")
    bybit = _FakeExchange("bybit")
    binance.fail_trade_connect = True

    bridge = SpreadLiveBridge(
        binance_adapter=binance,
        bybit_adapter=bybit,
        publish_callback=published.append,
        throttle_ms=0,
        stale_after_ms=1000,
        reconnect_backoff_seconds=(0,),
        now_provider=lambda: 1_700_000_000_500,
        sleep_func=lambda _seconds: asyncio.sleep(0),
    )

    payload = await bridge.connect("RAVEUSDT")
    await binance.emit_orderbook("RAVEUSDT", bid=10.0, ask=10.1, timestamp_ms=1_700_000_000_000)
    await bybit.emit_orderbook("RAVEUSDT", bid=10.6, ask=10.7, timestamp_ms=1_700_000_000_010)
    live = await bridge.refresh_state(force_publish=True)

    assert payload["connection_state"] in {"Connecting", "Connected"}
    assert live["connection_state"] == "Connected"
    assert live["is_valid"] is True
    assert live["trade_action"] == "SELL_SPREAD"


@pytest.mark.asyncio
async def test_live_bridge_connect_does_not_wait_for_optional_trade_streams():
    published = []
    binance = _FakeExchange("binance")
    bybit = _FakeExchange("bybit")
    binance.trade_connect_delay = 0.25

    bridge = SpreadLiveBridge(
        binance_adapter=binance,
        bybit_adapter=bybit,
        publish_callback=published.append,
        throttle_ms=0,
        stale_after_ms=1000,
        reconnect_backoff_seconds=(0,),
        now_provider=lambda: 1_700_000_000_500,
        sleep_func=lambda _seconds: asyncio.sleep(0),
    )

    payload = await asyncio.wait_for(bridge.connect("RAVEUSDT"), timeout=0.1)

    assert payload["canonical_symbol"] == "RAVEUSDT"
    assert binance.orderbook_connects == ["RAVEUSDT"]
    assert bybit.orderbook_connects == ["RAVEUSDT"]


@pytest.mark.asyncio
async def test_live_bridge_seeds_initial_state_from_snapshot_provider():
    published = []
    binance = _FakeExchange("binance")
    bybit = _FakeExchange("bybit")
    snapshot = SimpleNamespace(
        timestamp=SimpleNamespace(timestamp=lambda: 1_700_000_000.0),
        binance_bid=10.0,
        binance_ask=10.1,
        bybit_bid=10.6,
        bybit_ask=10.7,
        binance_last=10.2,
        bybit_last=10.5,
    )

    bridge = SpreadLiveBridge(
        binance_adapter=binance,
        bybit_adapter=bybit,
        publish_callback=published.append,
        seed_snapshot_provider=lambda _symbol: snapshot,
        throttle_ms=0,
        stale_after_ms=1000,
        now_provider=lambda: 1_700_000_010_500,
    )

    payload = await bridge.connect("RAVEUSDT")

    assert payload["canonical_symbol"] == "RAVEUSDT"
    assert payload["display_spread_pct"] > 0
    assert payload["raw_spread_pct"] > 0
    assert payload["connection_state"] == "Connecting"
