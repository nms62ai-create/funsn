"""Tests for the SDKExecutor (S strategy)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Optional

import pytest

from core.adaptive_bridge import BufferedSignal
from executor.sdk_executor import SDKExecutor, _compose_mab_reward
from storage.models import (
    EntryStrategy,
    OrderBookDepthSnapshot,
    OrderResult,
    TaskState,
    TradeTask,
)


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


class _FakeExchange:
    """Minimal stand-in for ExchangeAdapter used by SDKExecutor."""

    def __init__(self, *, name: str = "binance"):
        self.name = name
        self.has_credentials = True
        self.is_connected = True
        self.entry_calls: list[tuple[str, str, float]] = []
        self.close_calls: list[tuple[str, str, float]] = []
        self.depth_connected = False
        self.depth_disconnected = False
        self.trade_connected = False
        self.trade_disconnected = False
        self._trade_cb: Optional[Callable[[dict], Any]] = None
        self._depth_cb: Optional[Callable[[Any], Any]] = None
        self.entry_price_response: float = 100.0
        self.close_price_response: float = 101.0
        self.entry_status: str = "FILLED"
        self.close_status: str = "FILLED"

    async def connect_orderbook_depth(self, symbol, callback, *, depth=50):
        self.depth_connected = True
        self._depth_cb = callback

    async def disconnect_orderbook_depth(self, symbol, *, depth=50):
        self.depth_disconnected = True

    async def connect_market_trades(self, symbol, callback):
        self.trade_connected = True
        self._trade_cb = callback

    async def disconnect_market_trades(self, symbol):
        self.trade_disconnected = True

    async def prepare_trading_channel(self, symbol):
        return None

    async def place_market_order(self, symbol, side, quantity, reduce_only=False):
        self.entry_calls.append((symbol, side, quantity))
        return OrderResult(
            order_id="entry-1",
            status=self.entry_status,
            filled_price=self.entry_price_response,
            filled_qty=quantity,
        )

    async def market_close(self, symbol, side, quantity, suppress_reduceonly_reject_log=False):
        self.close_calls.append((symbol, side, quantity))
        return OrderResult(
            order_id="exit-1",
            status=self.close_status,
            filled_price=self.close_price_response,
            filled_qty=quantity,
        )


class _FakeBridge:
    """Bridge stub that replays a scripted sequence of signals."""

    enabled = True

    def __init__(self, signals: Optional[list[BufferedSignal]] = None):
        self._signals = list(signals or [])
        self.outcomes: list[dict] = []
        self._state = {
            "is_ready": True,
            "buckets_filled": 20,
            "vpin": 0.2,
            "rv_regime": 1.0,
        }
        self.on_trade_events: list[dict] = []
        self.on_book_events: list[Any] = []

    def on_trade(self, event):
        self.on_trade_events.append(event)
        return None

    def on_book(self, snapshot):
        self.on_book_events.append(snapshot)

    def state(self, symbol):
        return self._state

    def consume_entry_signal(self, symbol, *, direction, min_confidence, drain_others=True):
        for i, sig in enumerate(self._signals):
            if direction is not None and sig.direction != direction:
                continue
            if sig.confidence < float(min_confidence):
                continue
            return self._signals.pop(i)
        return None

    def report_outcome(self, **kwargs):
        self.outcomes.append(kwargs)
        return True


class _FakeDb:
    async def save_trade(self, record):
        return 1


def _make_task(**overrides) -> TradeTask:
    base = dict(
        id="task-s-test",
        exchange="binance",
        symbol="BTCUSDT",
        t0_time=datetime(2030, 1, 1, 0, 0, tzinfo=timezone.utc),
        quantity=1.0,
        funding_rate=0.01,
        strategy=EntryStrategy.SDK_ADAPTIVE,
        leverage=5,
    )
    base.update(overrides)
    return TradeTask(**{k: v for k, v in base.items() if k in TradeTask.__dataclass_fields__})


def _buffered_signal(*, confidence=0.8, direction="SELL_EXHAUSTION", signal_id="s1"):
    return BufferedSignal(
        signal_id=signal_id,
        symbol="BTCUSDT",
        direction=direction,
        confidence=confidence,
        timestamp=0.0,
        arm_id=1,
        vpin=0.2,
    )


# Virtual wall-clock keeping tests deterministic and fast.
class _Clock:
    def __init__(self, start_ms: int):
        self.now_ms = start_ms

    def advance(self, ms: int):
        self.now_ms += int(ms)

    def __call__(self) -> int:
        return self.now_ms


def _make_executor(
    *,
    signals=None,
    sdk_mode="primary",
    entry_window_ms=200,
    max_holding_ms=200,
    prewarm_seconds=0.0,
    start_offset_ms=0,
    exchange=None,
    bridge=None,
):
    task = _make_task(
        sdk_mode=sdk_mode,
        sdk_prewarm_seconds=prewarm_seconds,
        sdk_entry_window_ms=entry_window_ms,
        sdk_max_holding_ms=max_holding_ms,
        sdk_min_confidence=0.3,
    )
    t0_ms = int(task.t0_time.timestamp() * 1000)
    clock = _Clock(t0_ms + start_offset_ms)
    fake_ex = exchange or _FakeExchange()
    fake_bridge = bridge if bridge is not None else _FakeBridge(signals or [])
    executor = SDKExecutor(
        task=task,
        exchange=fake_ex,
        db=_FakeDb(),
        adaptive_bridge=fake_bridge,
        now_ms=clock,
    )
    return executor, fake_ex, fake_bridge, clock, t0_ms


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


def test_compose_mab_reward_penalizes_mae_and_holding_time():
    # Perfect trade: no mae, quick close -> reward == pure pnl%.
    r_perfect = _compose_mab_reward(
        pnl=1.0, fees=0.0, slippage=0.0,
        mae_abs=0.0, holding_ms=0.0, max_holding_ms=5000.0, notional=100.0,
    )
    assert r_perfect == pytest.approx(0.01)

    # Same PnL but 50% of max holding -> penalized by 0.05.
    r_slow = _compose_mab_reward(
        pnl=1.0, fees=0.0, slippage=0.0,
        mae_abs=0.0, holding_ms=2500.0, max_holding_ms=5000.0, notional=100.0,
    )
    assert r_slow < r_perfect
    assert r_slow == pytest.approx(0.01 - 0.05)

    # Same PnL but 0.5% MAE -> penalized by 0.25%.
    r_mae = _compose_mab_reward(
        pnl=1.0, fees=0.0, slippage=0.0,
        mae_abs=0.5, holding_ms=0.0, max_holding_ms=5000.0, notional=100.0,
    )
    assert r_mae < r_perfect
    assert r_mae == pytest.approx(0.01 - 0.0025)


def test_executor_enters_on_signal_and_closes_on_timeout():
    async def scenario():
        executor, ex, bridge, clock, t0_ms = _make_executor(
            signals=[_buffered_signal(confidence=0.9)],
            entry_window_ms=200,
            max_holding_ms=200,
            start_offset_ms=0,  # start already at T0
        )

        async def tick_clock():
            # Advance the clock past entry-window, then past the hard deadline.
            for _ in range(25):
                await asyncio.sleep(0)
                clock.advance(30)

        result_task = asyncio.create_task(executor.execute())
        await tick_clock()
        record = await asyncio.wait_for(result_task, timeout=1.0)

        assert ex.entry_calls and ex.entry_calls[0] == ("BTCUSDT", "BUY", 1.0)
        assert ex.close_calls and ex.close_calls[0] == ("BTCUSDT", "SELL", 1.0)
        assert record.status == "SUCCESS"
        assert record.entry_price == 100.0
        assert record.close_price == 101.0
        assert record.pnl == pytest.approx(1.0)
        # Outcome loop must have fired after close.
        assert len(bridge.outcomes) == 1
        assert bridge.outcomes[0]["signal_id"] == "s1"

    asyncio.run(scenario())


def test_executor_no_trade_when_no_signal_arrives():
    async def scenario():
        executor, ex, bridge, clock, t0_ms = _make_executor(
            signals=[],
            entry_window_ms=100,
            max_holding_ms=100,
            start_offset_ms=0,
        )

        async def tick_clock():
            for _ in range(20):
                await asyncio.sleep(0)
                clock.advance(20)

        result_task = asyncio.create_task(executor.execute())
        await tick_clock()
        record = await asyncio.wait_for(result_task, timeout=1.0)

        assert record.status == "NO_TRADE"
        assert not ex.entry_calls
        assert not ex.close_calls
        # Outcome loop fires even without a trade? No: we never consumed a signal.
        assert bridge.outcomes == []

    asyncio.run(scenario())


def test_executor_log_only_mode_reports_zero_outcome_and_skips_live_entry():
    async def scenario():
        executor, ex, bridge, clock, t0_ms = _make_executor(
            signals=[_buffered_signal(confidence=0.9)],
            entry_window_ms=200,
            max_holding_ms=200,
            start_offset_ms=0,
            sdk_mode="log_only",
        )

        async def tick_clock():
            for _ in range(25):
                await asyncio.sleep(0)
                clock.advance(30)

        result_task = asyncio.create_task(executor.execute())
        await tick_clock()
        record = await asyncio.wait_for(result_task, timeout=1.0)

        # log_only: signal consumed, but NO live order placed.
        assert record.status == "NO_TRADE"
        assert not ex.entry_calls
        assert not ex.close_calls
        # MAB still gets a zero-PnL outcome so the arm is acknowledged.
        assert len(bridge.outcomes) == 1
        outcome = bridge.outcomes[0]
        assert outcome["signal_id"] == "s1"
        assert outcome["pnl"] == 0.0


    asyncio.run(scenario())


def test_executor_rejects_entry_on_order_error_and_no_outcome_loss():
    async def scenario():
        ex = _FakeExchange()
        ex.entry_status = "ERROR"
        executor, _, bridge, clock, t0_ms = _make_executor(
            signals=[_buffered_signal(confidence=0.9)],
            entry_window_ms=200,
            max_holding_ms=200,
            start_offset_ms=0,
            exchange=ex,
        )

        async def tick_clock():
            for _ in range(25):
                await asyncio.sleep(0)
                clock.advance(30)

        result_task = asyncio.create_task(executor.execute())
        await tick_clock()
        record = await asyncio.wait_for(result_task, timeout=1.0)

        assert record.status == "NO_TRADE"
        assert ex.entry_calls and ex.entry_calls[0][1] == "BUY"
        assert not ex.close_calls  # no entry fill -> no close
        # MAB still gets a zero-PnL outcome because the signal was consumed
        # (otherwise the arm that produced this rejected entry would never
        # receive feedback and would keep getting re-sampled).
        assert len(bridge.outcomes) == 1
        assert bridge.outcomes[0]["pnl"] == 0.0

    asyncio.run(scenario())


def test_executor_only_consumes_sell_exhaustion_signals():
    async def scenario():
        # Seed with a BUY_EXHAUSTION first -- must be filtered out by the bridge.
        executor, ex, bridge, clock, t0_ms = _make_executor(
            signals=[
                _buffered_signal(direction="BUY_EXHAUSTION", signal_id="buy-1"),
                _buffered_signal(direction="SELL_EXHAUSTION", signal_id="sell-1"),
            ],
            entry_window_ms=200,
            max_holding_ms=200,
            start_offset_ms=0,
        )

        async def tick_clock():
            for _ in range(25):
                await asyncio.sleep(0)
                clock.advance(30)

        result_task = asyncio.create_task(executor.execute())
        await tick_clock()
        record = await asyncio.wait_for(result_task, timeout=1.0)

        assert record.status == "SUCCESS"
        # Outcome should reference the SELL signal, never the BUY one.
        assert len(bridge.outcomes) == 1
        assert bridge.outcomes[0]["signal_id"] == "sell-1"

    asyncio.run(scenario())


def test_executor_tracks_mae_and_mfe_from_trade_stream():
    async def scenario():
        executor, ex, bridge, clock, t0_ms = _make_executor(
            signals=[_buffered_signal(confidence=0.9)],
            entry_window_ms=200,
            max_holding_ms=200,
            start_offset_ms=0,
        )

        async def tick_clock_and_inject_trades():
            # Wait for executor to reach entry, then emit trade events so
            # MAE/MFE are tracked. The fake exchange stored the callback.
            await asyncio.sleep(0)
            clock.advance(20)
            await asyncio.sleep(0)
            # Price dips below entry (tracked as MAE), then spikes above.
            await ex._trade_cb({"symbol": "BTCUSDT", "price": 99.0, "timestamp": 0.0})
            await ex._trade_cb({"symbol": "BTCUSDT", "price": 102.5, "timestamp": 0.0})
            for _ in range(25):
                await asyncio.sleep(0)
                clock.advance(30)

        result_task = asyncio.create_task(executor.execute())
        await tick_clock_and_inject_trades()
        record = await asyncio.wait_for(result_task, timeout=1.0)

        assert record.status == "SUCCESS"
        assert len(bridge.outcomes) == 1
        outcome = bridge.outcomes[0]
        # MAE captured the dip to 99 (entry 100) -> 1 unit, MFE the spike to 102.5 -> 2.5 units.
        assert outcome["mae"] == pytest.approx(1.0)
        assert outcome["mfe"] == pytest.approx(2.5)

    asyncio.run(scenario())
