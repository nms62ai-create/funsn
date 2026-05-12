"""Tests for the L1/L residual-position race condition fix.

Covers:
1. Phase 5 retry: when shadow inferred fills but first exposure returns 0,
   subsequent retries pick up the lagging fill.
2. Phase 7 safety wait: always applies (even in NO_TRADE), catches late fills.
3. L1 management: market_close returning NO_POSITION triggers exposure check
   and retry close.
4. L1 preset: lc_safety_wait_s is explicitly set to 1.0.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from typing import Optional

import pytest

from executor.lc_executor import LiquidityCatchExecutor
from executor.lc_state import LadderOrderState, ShadowPosition
from storage.models import EntryStrategy, TaskState, TradeStatus, TradeTask


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


class _FakeLcExchange:
    def __init__(self, *, mark_price: float = 100.0):
        self.mark_price = mark_price
        self.placed_orders = []
        self.cancelled_symbols = []
        self.market_close_calls = []
        self.market_close_results = []  # scripted results for market_close
        self.exposure_sequence = []     # scripted exposure responses
        self._exposure_call_count = 0
        self.income_rows = []
        self.income_calls = []

    async def get_mark_price(self, symbol: str):
        return self.mark_price

    async def get_exchange_info(self, symbol: str):
        return {"tick_size": 0.01, "step_size": 0.001, "quantity_precision": 3}

    async def place_limit_order(self, symbol, side, price, quantity):
        self.placed_orders.append({"symbol": symbol, "side": side, "price": price, "quantity": quantity})
        class _R:
            order_id = f"ord-{len(self.placed_orders)}"
        return _R()

    async def cancel_all_orders(self, symbol):
        self.cancelled_symbols.append(symbol)
        return True

    async def get_symbol_exposure(self, symbol):
        if self.exposure_sequence:
            idx = min(self._exposure_call_count, len(self.exposure_sequence) - 1)
            self._exposure_call_count += 1
            return dict(self.exposure_sequence[idx])
        self._exposure_call_count += 1
        return {"position_qty": 0.0, "entry_price": 0.0}

    async def market_close(self, symbol, side, quantity, suppress_reduceonly_reject_log=False):
        self.market_close_calls.append({"symbol": symbol, "side": side, "quantity": quantity})
        if self.market_close_results:
            return self.market_close_results.pop(0)
        class _R:
            status = "FILLED"
        return _R()

    async def connect_market_trades(self, symbol, callback):
        pass

    async def disconnect_market_trades(self, symbol):
        pass

    async def get_depth_snapshot(self, symbol, limit=1000):
        return {"lastUpdateId": 100, "bids": [["99.8", "5.0"]], "asks": [["100.1", "4.0"]]}

    async def connect_diff_depth(self, symbol, callback):
        pass

    async def disconnect_diff_depth(self, symbol):
        pass

    def is_trading_channel_ready(self):
        return True

    def is_market_trades_connected(self, symbol):
        return True

    def is_diff_depth_connected(self, symbol):
        return True

    async def sync_time(self):
        pass

    def get_time_offset_ms(self):
        return 0

    async def get_income_history(self, symbol, start_time_ms, limit=100):
        self.income_calls.append(symbol)
        return self.income_rows


def _make_task(**kwargs):
    task = TradeTask(
        id="task-race-1",
        exchange="binance",
        symbol="BTCUSDT",
        t0_time=datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc),
        quantity=1.0,
        funding_rate=0.02,
        strategy=EntryStrategy.LIQUIDITY_CATCH_SIMPLE,
        leverage=5,
        tick_size=0.01,
    )
    for key, value in kwargs.items():
        setattr(task, key, value)
    return task


# ---------------------------------------------------------------------------
# Phase 5: retry exposure when shadow has inferred fills
# ---------------------------------------------------------------------------


def test_phase5_retries_exposure_when_inferred_fills_exist():
    """Phase 5 should retry get_symbol_exposure when shadow inferred fills
    but first exposure returns 0 (lagging fill on Binance)."""
    async def scenario():
        exchange = _FakeLcExchange()
        # First call returns 0, second returns the real position.
        exchange.exposure_sequence = [
            {"position_qty": 0.0, "entry_price": 0.0},
            {"position_qty": 0.0, "entry_price": 0.0},
            {"position_qty": 1.0, "entry_price": 99.5},
        ]
        task = _make_task(lc_safety_wait_s=0.0)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        # Simulate that shadow detected a fill during blackout.
        executor._shadow = ShadowPosition()
        executor._shadow.inferred_qty = 1.0
        executor._shadow.inferred_value = 99.5

        await executor._run_phase_5_reconciliation()

        # Should have retried and found the position.
        assert executor._shadow_position_qty == 1.0
        # At least 2 exposure calls (first returned 0, retry found it).
        assert exchange._exposure_call_count >= 2

    asyncio.run(scenario())


def test_phase5_no_retry_when_no_inferred_fills():
    """Phase 5 should NOT retry when shadow has no inferred fills (no reason to suspect lag)."""
    async def scenario():
        exchange = _FakeLcExchange()
        exchange.exposure_sequence = [
            {"position_qty": 0.0, "entry_price": 0.0},
        ]
        task = _make_task(lc_safety_wait_s=0.0)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._shadow = ShadowPosition()
        # No inferred fills -> max_retries=1.

        await executor._run_phase_5_reconciliation()

        assert executor._shadow_position_qty == 0.0
        assert exchange._exposure_call_count == 1

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# Phase 7: safety wait always applies (even in NO_TRADE)
# ---------------------------------------------------------------------------


def test_phase7_safety_wait_applies_even_for_no_trade():
    """Phase 7 must wait lc_safety_wait_s even when status is NO_TRADE,
    because a lagging fill can appear after Phase 5 declared NO_TRADE."""
    async def scenario():
        exchange = _FakeLcExchange()
        # First exposure call (during safety wait) returns 0, second returns position.
        exchange.exposure_sequence = [
            {"position_qty": 0.0, "entry_price": 0.0},
            {"position_qty": 0.0, "entry_price": 0.0},
            {"position_qty": 1.0, "entry_price": 99.5},
        ]
        task = _make_task(lc_safety_wait_s=0.01)  # tiny wait for test speed
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange="binance", symbol="BTCUSDT", side="BUY",
            quantity=1.0, funding_rate=0.02, strategy="L1",
            leverage=5, status=TradeStatus.NO_TRADE.value,
            t0_time=task.t0_time.isoformat(),
        )

        await executor._run_phase_7_post_trade_cleanup()
        await asyncio.sleep(0)

        # Phase 7 should have found the residual position and closed it.
        assert any(c["side"] == "SELL" and c["quantity"] == 1.0 for c in exchange.market_close_calls)
        assert executor._trade_record.status == TradeStatus.FAILED.value

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# L1 management: market_close NO_POSITION triggers exposure check + retry
# ---------------------------------------------------------------------------


def test_l1_management_retries_close_on_no_position():
    """When market_close returns NO_POSITION, L1 should check exposure and retry."""
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)

        class _NoPositionResult:
            status = "NO_POSITION"

        class _FilledResult:
            status = "FILLED"

        exchange.market_close_results = [_NoPositionResult(), _FilledResult()]
        exchange.exposure_sequence = [
            {"position_qty": 1.0, "entry_price": 99.5},  # for Phase 6 entry
            {"position_qty": 1.0, "entry_price": 99.5},  # after NO_POSITION check
        ]

        task = _make_task(
            strategy=EntryStrategy.LIQUIDITY_CATCH_SIMPLE,
            lc_stop_loss_pct=0.01,
            lc_take_profit_factor=0.8,
            lc_management_timeout_s=0.01,  # immediate timeout
            lc_safety_wait_s=0.0,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._shadow_position_qty = 1.0
        executor._shadow = ShadowPosition()
        executor._shadow.reconcile(position_qty=1.0, entry_price=99.5)
        executor._analysis_result = {"median_drop_multiple": 1.0, "median_rebound_ratio": 0.5}
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange="binance", symbol="BTCUSDT", side="BUY",
            quantity=1.0, funding_rate=0.02, strategy="L1",
            leverage=5, status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )

        await executor._run_phase_6_management()

        # Should have called market_close twice: first returned NO_POSITION,
        # then after exposure check found qty=1, retried.
        assert len(exchange.market_close_calls) == 2
        assert exchange.market_close_calls[0]["side"] == "SELL"
        assert exchange.market_close_calls[1]["side"] == "SELL"

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# L1 preset: lc_safety_wait_s is explicitly set
# ---------------------------------------------------------------------------


def test_l1_preset_includes_safety_wait():
    """The L1 WS payload must explicitly set lc_safety_wait_s."""
    from ws.handlers.trading import _create_l1_payload

    payload = _create_l1_payload({"exchange": "binance", "symbol": "BTCUSDT"})
    assert "lc_safety_wait_s" in payload
    assert payload["lc_safety_wait_s"] == 1.0
