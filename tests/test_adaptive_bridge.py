from dataclasses import dataclass

from core.adaptive_bridge import AdaptiveBridge
from storage.models import OrderBookDepthSnapshot


@dataclass
class _State:
    is_ready: bool = True
    vpin: float = 0.1
    sell_exhaustion_z: float = 0.0
    buy_exhaustion_z: float = 0.0
    pending_signals_count: int = 0
    buckets_filled: int = 0


class _FakeSdk:
    def __init__(self, state=None):
        self.registered = []
        self.trades = []
        self.books = []
        self._state = state or _State()

    def register_symbol(self, symbol: str):
        self.registered.append(symbol)

    def on_trade(self, tick):
        self.trades.append(tick)
        return None

    def on_book_update(self, snapshot):
        self.books.append(snapshot)

    def get_state(self, symbol: str):
        return self._state


def test_off_mode_never_blocks_and_does_not_require_sdk():
    bridge = AdaptiveBridge(mode="off")

    assert bridge.on_trade({"symbol": "BTCUSDT", "price": 100.0, "quantity": 1.0}) is None
    assert bridge.exit_guard("BTCUSDT") is None
    assert bridge.state("BTCUSDT") == {"mode": "off", "enabled": False}


def test_log_only_returns_state_but_never_exits():
    sdk = _FakeSdk(_State(sell_exhaustion_z=10.0))
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)

    assert bridge.exit_guard("BTCUSDT") is None
    assert bridge.state("BTCUSDT")["sell_exhaustion_z"] == 10.0


def test_guard_exits_on_aggressive_sell_continuation():
    sdk = _FakeSdk(_State(is_ready=True, sell_exhaustion_z=3.1))
    bridge = AdaptiveBridge(mode="guard", sdk=sdk, sell_z_exit_threshold=2.5)

    assert bridge.exit_guard("BTCUSDT") == "sdk_sell_flow_continuation"


def test_trade_mapping_uses_bybit_sell_as_buyer_maker():
    sdk = _FakeSdk()
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)

    bridge.on_trade({
        "symbol": "BTCUSDT",
        "price": 100.5,
        "quantity": 2.75,
        "side": "Sell",
        "timestamp": 1000,
    })

    tick = sdk.trades[0]
    assert tick.symbol == "BTCUSDT"
    assert tick.price == 100.5
    assert tick.quantity == 2.75
    assert tick.is_buyer_maker is True
    assert tick.timestamp == 1000


def test_depth_mapping_uses_top_book_for_obi():
    sdk = _FakeSdk()
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)

    bridge.on_book(OrderBookDepthSnapshot(
        symbol="BTCUSDT",
        bids=[(99.5, 10.0), (99.0, 20.0)],
        asks=[(100.0, 5.0), (100.5, 30.0)],
        timestamp=1000,
        depth=50,
    ))

    book = sdk.books[0]
    assert book.symbol == "BTCUSDT"
    assert book.best_bid == 99.5
    assert book.best_ask == 100.0
    assert book.bid_vol == 10.0
    assert book.ask_vol == 5.0


# ---------------------------------------------------------------------------
# Entry-signal channel + outcome loop (SDK v1.2 extensions)
# ---------------------------------------------------------------------------


class _FakeDirection:
    """Stand-in for adaptive_sdk.ExhaustionType enum members."""

    def __init__(self, name):
        self.name = name


_SELL = _FakeDirection("SELL_EXHAUSTION")
_BUY = _FakeDirection("BUY_EXHAUSTION")


class _FakeMetrics:
    def __init__(self, vpin=0.2):
        self.vpin = vpin


class _FakeSignal:
    def __init__(
        self,
        *,
        signal_id,
        symbol,
        direction=_SELL,
        confidence=0.9,
        ts=0.0,
        arm_id=1,
        vpin=0.2,
    ):
        self.signal_id = signal_id
        self.symbol = symbol
        self.exhaustion_type = direction
        self.confidence = confidence
        self.timestamp = ts
        self.arm_id = arm_id
        self.metrics = _FakeMetrics(vpin)


class _ScriptedSignalSdk:
    """Fake SDK that replays a scripted sequence of Signal objects from on_trade.

    ``report_outcome`` captures its calls so tests can assert the bridge
    forwards arguments correctly.
    """

    def __init__(self, signals):
        self._signals = list(signals)
        self.registered = []
        self.trades = []
        self.books = []
        self.outcomes = []
        self._state = _State()

    def register_symbol(self, symbol):
        self.registered.append(symbol)

    def on_trade(self, tick):
        self.trades.append(tick)
        if not self._signals:
            return None
        return self._signals.pop(0)

    def on_book_update(self, snapshot):
        self.books.append(snapshot)

    def get_state(self, symbol):
        return self._state

    def report_outcome(self, symbol, outcome):
        self.outcomes.append((symbol, outcome))
        # Default: acknowledge first call for a given signal_id.
        acked = {o.signal_id for _, o in self.outcomes[:-1]}
        return outcome.signal_id not in acked


def _fake_trade_event(symbol="BTCUSDT"):
    return {
        "symbol": symbol,
        "price": 100.0,
        "quantity": 1.0,
        "side": "Sell",
        "timestamp": 0.0,
    }


def test_entry_channel_buffers_sell_signal_from_on_trade():
    sdk = _ScriptedSignalSdk([
        _FakeSignal(signal_id="s1", symbol="BTCUSDT", direction=_SELL, confidence=0.8),
    ])
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)

    emitted = bridge.on_trade(_fake_trade_event())
    assert emitted is not None
    buffered = bridge.peek_entry_signals("BTCUSDT")
    assert len(buffered) == 1
    assert buffered[0].signal_id == "s1"
    assert buffered[0].direction == "SELL_EXHAUSTION"
    assert buffered[0].confidence == 0.8


def test_consume_entry_signal_filters_by_direction():
    sdk = _ScriptedSignalSdk([
        _FakeSignal(signal_id="buy-1", symbol="BTCUSDT", direction=_BUY),
        _FakeSignal(signal_id="sell-1", symbol="BTCUSDT", direction=_SELL),
    ])
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)

    bridge.on_trade(_fake_trade_event())
    bridge.on_trade(_fake_trade_event())

    # Default direction filter -> SELL_EXHAUSTION; the BUY one must be dropped.
    got = bridge.consume_entry_signal("BTCUSDT")
    assert got is not None
    assert got.signal_id == "sell-1"
    # Nothing left now.
    assert bridge.consume_entry_signal("BTCUSDT") is None


def test_consume_entry_signal_keeps_others_when_drain_disabled():
    sdk = _ScriptedSignalSdk([
        _FakeSignal(signal_id="buy-1", symbol="BTCUSDT", direction=_BUY),
        _FakeSignal(signal_id="sell-1", symbol="BTCUSDT", direction=_SELL),
    ])
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)
    bridge.on_trade(_fake_trade_event())
    bridge.on_trade(_fake_trade_event())

    got = bridge.consume_entry_signal("BTCUSDT", drain_others=False)
    assert got is not None and got.signal_id == "sell-1"
    # Buy signal must still be in the buffer.
    remaining = bridge.peek_entry_signals("BTCUSDT")
    assert len(remaining) == 1 and remaining[0].signal_id == "buy-1"


def test_consume_entry_signal_respects_min_confidence():
    sdk = _ScriptedSignalSdk([
        _FakeSignal(signal_id="low", symbol="BTCUSDT", direction=_SELL, confidence=0.2),
        _FakeSignal(signal_id="high", symbol="BTCUSDT", direction=_SELL, confidence=0.9),
    ])
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)
    bridge.on_trade(_fake_trade_event())
    bridge.on_trade(_fake_trade_event())

    got = bridge.consume_entry_signal("BTCUSDT", min_confidence=0.5)
    # Low-confidence entry is dropped; high-confidence one is returned.
    assert got is not None and got.signal_id == "high"
    assert bridge.peek_entry_signals("BTCUSDT") == []


def test_entry_buffer_respects_size_cap_fifo():
    sdk = _ScriptedSignalSdk([
        _FakeSignal(signal_id=f"s{i}", symbol="BTCUSDT", direction=_SELL)
        for i in range(5)
    ])
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk, entry_buffer_size=3)
    for _ in range(5):
        bridge.on_trade(_fake_trade_event())

    ids = [s.signal_id for s in bridge.peek_entry_signals("BTCUSDT")]
    # FIFO eviction -> oldest two were dropped.
    assert ids == ["s2", "s3", "s4"]
    assert bridge.stats()["signals_dropped_buffer_full"] == 2


def test_report_outcome_forwards_to_sdk_and_is_idempotent():
    sdk = _ScriptedSignalSdk([
        _FakeSignal(signal_id="s1", symbol="BTCUSDT", direction=_SELL, confidence=0.9),
    ])
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)
    bridge.on_trade(_fake_trade_event())

    ok = bridge.report_outcome(
        signal_id="s1",
        pnl=1.0,
        fees=0.05,
        slippage=0.02,
        mfe=1.2,
        mae=0.3,
        holding_time_ms=1500.0,
    )
    assert ok is True
    assert len(sdk.outcomes) == 1
    symbol, outcome = sdk.outcomes[0]
    assert symbol == "BTCUSDT"
    assert outcome.signal_id == "s1"
    assert outcome.pnl == 1.0
    assert outcome.fees == 0.05
    assert outcome.slippage == 0.02
    assert outcome.mfe == 1.2
    assert outcome.mae == 0.3
    assert outcome.holding_time_ms == 1500.0

    # Second call with same id -> SDK reports not-applied; bridge returns False.
    assert bridge.report_outcome(signal_id="s1", pnl=2.0) is False
    # Counters track both paths.
    stats = bridge.stats()
    assert stats["outcomes_reported"] == 1
    assert stats["outcomes_unknown_signal"] == 1


def test_report_outcome_unknown_signal_without_symbol_returns_false():
    sdk = _ScriptedSignalSdk([])  # never emits anything
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)

    assert bridge.report_outcome(signal_id="nope", pnl=1.0) is False
    assert sdk.outcomes == []


def test_report_outcome_wrong_symbol_is_rejected():
    sdk = _ScriptedSignalSdk([
        _FakeSignal(signal_id="s1", symbol="BTCUSDT", direction=_SELL),
    ])
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)
    bridge.on_trade(_fake_trade_event())

    ok = bridge.report_outcome(signal_id="s1", symbol="ETHUSDT", pnl=1.0)
    assert ok is False
    assert sdk.outcomes == []  # SDK never called


def test_off_mode_skips_entry_buffering_and_outcome():
    bridge = AdaptiveBridge(mode="off")
    # Nothing is buffered in off mode.
    assert bridge.on_trade(_fake_trade_event()) is None
    assert bridge.peek_entry_signals("BTCUSDT") == []
    assert bridge.report_outcome(signal_id="x", pnl=1.0) is False


def test_state_exposes_new_v1_2_telemetry_fields():
    sdk = _ScriptedSignalSdk([])
    # Enrich the fake SDK state with the new fields.
    sdk._state = _State()
    sdk._state.rv_regime = 2.0
    sdk._state.sell_exhaustion_z_velocity = 1.5
    sdk._state.buy_exhaustion_z_velocity = -0.3
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)

    s = bridge.state("BTCUSDT")
    assert s["rv_regime"] == 2.0
    assert s["sell_exhaustion_z_velocity"] == 1.5
    assert s["buy_exhaustion_z_velocity"] == -0.3


# ---------------------------------------------------------------------------
# End-to-end: real SDK drives the bridge (no fakes)
# ---------------------------------------------------------------------------


def _real_sdk_with_fast_warmup():
    """Construct a real SDK wired to a funding-mode-ish SymbolConfig."""
    from adaptive_sdk import AdaptiveAnalyticsSDK, GlobalConfig, SymbolConfig

    cfg = SymbolConfig(
        fixed_bucket_size=10.0,
        vpin_window=10,
        min_buckets_for_vpin=5,
        min_ticks_for_z=50,
        flow_window_ms=200,
        flow_lambda=0.3,
        price_extrema_window_ms=3000,
        vpin_mid=0.3,
        vpin_high=0.9,
        z_thresholds=(0.5, 1.0, 1.5),
        z_scale=0.3,
    )
    sdk = AdaptiveAnalyticsSDK(GlobalConfig())
    sdk.register_symbol("X", cfg)
    return sdk


def _drive_warmup_and_burst(bridge, symbol="X"):
    """Force the real SDK to emit a SELL_EXHAUSTION signal through the bridge."""
    import random

    random.seed(11)
    ts = 0.0
    for i in range(200):
        side = "Buy" if (i % 2 == 0) else "Sell"
        price = 100.0 + (i % 5) * 0.01 + random.uniform(-0.005, 0.005)
        qty = 0.25 + random.uniform(0.0, 0.2)
        bridge.on_trade({
            "symbol": symbol,
            "price": price,
            "quantity": qty,
            "side": side,
            "timestamp": ts,
        })
        ts += 0.02
    # Burst of sells while price stays above local_low.
    for _ in range(60):
        bridge.on_trade({
            "symbol": symbol,
            "price": 100.10,
            "quantity": 5.0,
            "side": "Sell",
            "timestamp": ts,
        })
        ts += 0.01


def test_real_sdk_emits_signal_and_bridge_closes_outcome_loop():
    sdk = _real_sdk_with_fast_warmup()
    bridge = AdaptiveBridge(mode="log_only", sdk=sdk)
    bridge._registered.add("X")  # register happened via sdk fixture above

    _drive_warmup_and_burst(bridge, "X")

    buffered = bridge.peek_entry_signals("X")
    assert buffered, "real SDK should have emitted at least one signal"
    # Strategy requirement: funding-mode consumes only SELL_EXHAUSTION.
    got = bridge.consume_entry_signal("X", direction="SELL_EXHAUSTION")
    assert got is not None
    assert got.direction == "SELL_EXHAUSTION"

    # Outcome loop closes through to the MAB.
    ok = bridge.report_outcome(
        signal_id=got.signal_id,
        pnl=1.0,
        fees=0.1,
        slippage=0.05,
        mfe=1.5,
        mae=0.3,
        holding_time_ms=2000.0,
    )
    assert ok is True
    assert bridge.stats()["outcomes_reported"] == 1
