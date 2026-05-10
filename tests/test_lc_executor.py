import asyncio
import time
from datetime import datetime, timezone
from datetime import timedelta
from unittest.mock import patch

import pytest

from executor.lc_executor import LiquidityCatchExecutor
from executor.lc_state import LadderOrderState
from storage.models import EntryStrategy, TaskState, TradeStatus, TradeTask


class _FakeLcExchange:
    def __init__(self, *, mark_price: float = 100.0, mark_price_sequence=None):
        self.mark_price = mark_price
        self.mark_price_sequence = list(mark_price_sequence or [])
        self.mark_price_requests = 0
        self.placed_orders = []
        self.cancelled_symbols = []
        self.exposure = {"position_qty": 0.0, "entry_price": 0.0}
        self.market_trade_connects = []
        self.market_trade_disconnects = []
        self.diff_depth_connects = []
        self.diff_depth_disconnects = []
        self.market_close_calls = []
        self.income_rows = []
        self.income_calls = []
        self.depth_snapshot_calls = 0
        self.sync_calls = 0
        self.prepare_calls = []
        self.sync_delay_s = 0.0
        self.prepare_delay_s = 0.0
        self.market_trade_delay_s = 0.0
        self.depth_snapshot_delay_s = 0.0
        self.diff_depth_delay_s = 0.0
        self.trading_channel_ready = True
        self.market_trades_connected = True
        self.diff_depth_connected = True
        self.depth_snapshot = {
            "lastUpdateId": 100,
            "bids": [["99.8", "5.0"], ["99.4", "7.0"], ["98.6", "12.0"], ["98.4", "65.0"], ["98.3", "60.0"], ["98.2", "55.0"]],
            "asks": [["100.1", "4.0"], ["100.2", "4.0"]],
        }

    async def get_mark_price(self, symbol: str):
        self.mark_price_requests += 1
        if self.mark_price_sequence:
            return self.mark_price_sequence.pop(0)
        return self.mark_price

    async def get_exchange_info(self, symbol: str):
        return {
            "tick_size": 0.01,
            "step_size": 0.001,
            "quantity_precision": 3,
        }

    async def place_limit_order(self, symbol: str, side: str, price: float, quantity: float):
        self.placed_orders.append({
            "symbol": symbol,
            "side": side,
            "price": price,
            "quantity": quantity,
        })

        class _Result:
            order_id = f"ord-{len(self.placed_orders)}"

        return _Result()

    async def cancel_all_orders(self, symbol: str):
        self.cancelled_symbols.append(symbol)
        return True

    async def get_symbol_exposure(self, symbol: str):
        if isinstance(self.exposure, list):
            if len(self.exposure) > 1:
                return dict(self.exposure.pop(0))
            return dict(self.exposure[0])
        return dict(self.exposure)

    async def market_close(self, symbol: str, side: str, quantity: float):
        self.market_close_calls.append({
            "symbol": symbol,
            "side": side,
            "quantity": quantity,
        })

        class _Result:
            status = "FILLED"

        return _Result()

    async def connect_market_trades(self, symbol: str, callback):
        if self.market_trade_delay_s > 0:
            await asyncio.sleep(self.market_trade_delay_s)
        self.market_trade_connects.append(symbol)
        self.market_trade_callback = callback

    async def disconnect_market_trades(self, symbol: str):
        self.market_trade_disconnects.append(symbol)

    async def get_depth_snapshot(self, symbol: str, limit: int = 1000):
        self.depth_snapshot_calls += 1
        if self.depth_snapshot_delay_s > 0:
            await asyncio.sleep(self.depth_snapshot_delay_s)
        return dict(self.depth_snapshot)

    async def connect_diff_depth(self, symbol: str, callback):
        if self.diff_depth_delay_s > 0:
            await asyncio.sleep(self.diff_depth_delay_s)
        self.diff_depth_connects.append(symbol)
        self.diff_depth_callback = callback

    async def disconnect_diff_depth(self, symbol: str):
        self.diff_depth_disconnects.append(symbol)

    async def get_income_history(self, symbol: str, start_time_ms: int, limit: int = 100):
        self.income_calls.append({
            "symbol": symbol,
            "start_time_ms": start_time_ms,
            "limit": limit,
        })
        return list(self.income_rows)

    async def sync_time(self):
        if self.sync_delay_s > 0:
            await asyncio.sleep(self.sync_delay_s)
        self.sync_calls += 1

    async def prepare_trading_channel(self, symbol: str):
        if self.prepare_delay_s > 0:
            await asyncio.sleep(self.prepare_delay_s)
        self.prepare_calls.append(symbol)

    def is_trading_channel_ready(self) -> bool:
        return bool(self.trading_channel_ready)

    def is_market_trades_connected(self, symbol: str) -> bool:
        return bool(self.market_trades_connected)

    def is_diff_depth_connected(self, symbol: str) -> bool:
        return bool(self.diff_depth_connected)


def _make_task(**kwargs):
    task = TradeTask(
        id="task-1",
        exchange="binance",
        symbol="BTCUSDT",
        t0_time=datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc),
        quantity=1.0,
        funding_rate=0.02,
        strategy=EntryStrategy.LIQUIDITY_CATCH,
        leverage=5,
        tick_size=0.01,
    )
    for key, value in kwargs.items():
        setattr(task, key, value)
    return task


def test_lc_executor_places_evenly_spread_ladder_inside_flush_zone():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(
            lc_ladder_count=3,
            lc_ladder_weights=[0.2, 0.3, 0.5],
            lc_zone_width_pct=0.5,
            lc_test_mode=False,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {"median_drop_multiple": 0.8}

        await executor._run_phase_3_ladder_placement()

        prices = [row["price"] for row in exchange.placed_orders]
        qtys = [row["quantity"] for row in exchange.placed_orders]

        assert prices == [98.4, 97.9, 97.4]
        assert qtys == [0.2, 0.3, 0.5]

    asyncio.run(scenario())


def test_lc_executor_uses_last_tape_price_as_reference_in_live_mode():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(
            lc_ladder_count=2,
            lc_ladder_weights=[0.35, 0.65],
            lc_zone_width_pct=0.5,
            lc_test_mode=False,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {"median_drop_multiple": 0.8}
        executor._last_tape_price = 101.0

        await executor._run_phase_3_ladder_placement()

        prices = [row["price"] for row in exchange.placed_orders]

        assert prices == [99.38, 98.37]

    asyncio.run(scenario())


def test_lc_executor_uses_mark_price_as_reference_in_test_mode():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(
            lc_ladder_count=2,
            lc_ladder_weights=[0.35, 0.65],
            lc_zone_width_pct=0.5,
            lc_test_mode=True,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {"median_drop_multiple": 0.8}
        executor._last_tape_price = 101.0

        await executor._run_phase_3_ladder_placement()

        prices = [row["price"] for row in exchange.placed_orders]

        assert prices == [99.38, 98.37]

    asyncio.run(scenario())


def test_lc_executor_uses_test_drop_multiple_override_in_test_mode():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(
            lc_ladder_count=2,
            lc_ladder_weights=[0.35, 0.65],
            lc_zone_width_pct=0.5,
            lc_test_mode=True,
            lc_test_drop_multiple=1.5,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {"median_drop_multiple": 0.8}

        await executor._run_phase_3_ladder_placement()

        prices = [row["price"] for row in exchange.placed_orders]

        assert prices == [97.0, 96.0]

    asyncio.run(scenario())


def test_lc_executor_syncs_clock_and_prepares_trading_channel_in_warmup():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.diff_depth_connected = False
        task = _make_task(
            t0_time=datetime(2026, 4, 12, 8, 0, 1, tzinfo=timezone.utc),
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._clock_offset_ms = 10_000_000

        async def fake_start_market_trade_feed():
            return

        async def fake_start_depth_feed():
            return

        executor._start_market_trade_feed = fake_start_market_trade_feed
        executor._start_depth_feed = fake_start_depth_feed

        await executor._run_phase_2_warmup()
        await asyncio.sleep(0)

        assert exchange.sync_calls >= 1
        assert exchange.prepare_calls == ["BTCUSDT"]
        await executor._cancel_background_warmup_tasks()

    asyncio.run(scenario())


def test_lc_executor_warmup_runs_prewarm_tasks_in_parallel():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.diff_depth_connected = False
        exchange.sync_delay_s = 0.05
        exchange.prepare_delay_s = 0.05
        exchange.market_trade_delay_s = 0.05
        exchange.depth_snapshot_delay_s = 0.05
        exchange.diff_depth_delay_s = 0.05
        task = _make_task(
            t0_time=datetime.now(timezone.utc),
            lc_placement_offset_ms=0,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._wait_for_execution_readiness = lambda _deadline_ms: asyncio.sleep(0, result=True)

        started = time.perf_counter()
        await executor._run_phase_2_warmup()
        await asyncio.sleep(0.08)
        elapsed = time.perf_counter() - started

        assert elapsed < 0.16
        assert exchange.sync_calls >= 1
        assert exchange.prepare_calls == ["BTCUSDT"]
        assert exchange.market_trade_connects == ["BTCUSDT"]
        assert exchange.diff_depth_connects == ["BTCUSDT"]
        await executor._cancel_background_warmup_tasks()

    asyncio.run(scenario())


def test_lc_executor_warmup_does_not_block_on_slow_background_connect_attempts():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.sync_delay_s = 0.3
        exchange.prepare_delay_s = 0.3
        exchange.market_trade_delay_s = 0.3
        exchange.depth_snapshot_delay_s = 0.3
        exchange.diff_depth_delay_s = 0.3
        task = _make_task(
            t0_time=datetime.now(timezone.utc),
            lc_placement_offset_ms=0,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())

        async def fake_wait_for_execution_readiness(_deadline_ms):
            return False

        executor._wait_for_execution_readiness = fake_wait_for_execution_readiness

        started = time.perf_counter()
        await executor._run_phase_2_warmup()
        elapsed = time.perf_counter() - started

        assert elapsed < 0.1
        await executor._cancel_background_warmup_tasks()

    asyncio.run(scenario())


def test_lc_executor_warmup_uses_numeric_placement_offset_ms():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(
            t0_time=datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc),
            lc_placement_offset_ms=1000,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        captured = {}

        async def fake_wait_for_execution_readiness(deadline_ms):
            captured["deadline_ms"] = deadline_ms
            return True

        executor._wait_for_execution_readiness = fake_wait_for_execution_readiness
        executor._sync_exchange_clock = lambda: asyncio.sleep(0)
        executor._start_market_trade_feed = lambda: asyncio.sleep(0)
        executor._start_depth_feed = lambda: asyncio.sleep(0)
        prepare_channel = lambda _symbol: asyncio.sleep(0)
        exchange.prepare_trading_channel = prepare_channel

        await executor._run_phase_2_warmup()

        assert captured["deadline_ms"] == int(task.t0_time.timestamp() * 1000) - 1000

        await executor._cancel_background_warmup_tasks()

    asyncio.run(scenario())


def test_lc_executor_analysis_waits_until_30s_before_t0_for_prewarm():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        t0 = datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc)
        task = _make_task(t0_time=t0)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())

        class _Analyzer:
            async def analyze_past_events(self, symbol, funding_rate, current_t0):
                return {
                    "confidence": "medium",
                    "median_drop_multiple": 1.0,
                    "median_rebound_ratio": 0.5,
                }

        executor._analyzer = _Analyzer()
        timestamps = iter([
            int((t0 - timedelta(seconds=45)).timestamp() * 1000),
            int((t0 - timedelta(seconds=31)).timestamp() * 1000),
            int((t0 - timedelta(seconds=29, milliseconds=900)).timestamp() * 1000),
        ])
        sleeps = []

        def fake_now_ms():
            return next(timestamps)

        async def fake_sleep(seconds):
            sleeps.append(seconds)

        executor._exchange_now_ms = fake_now_ms
        executor._log_nowait = lambda *args, **kwargs: None
        with patch("executor.lc_executor.asyncio.sleep", new=fake_sleep):
            await executor._run_phase_1_analysis()

        assert len(sleeps) == 2
        assert all(seconds == 0.5 for seconds in sleeps)

    asyncio.run(scenario())


def test_lc_executor_analysis_log_includes_history_source_and_expected_drop_pct():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(t0_time=datetime.now(timezone.utc))
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        seen = []
        executor._log_nowait = lambda message, level="INFO": seen.append((level, message))

        class _Analyzer:
            async def analyze_past_events(self, symbol, funding_rate, current_t0):
                return {
                    "confidence": "medium",
                    "history_source": "all",
                    "same_symbol_event_count": 1,
                    "selected_event_count": 8,
                    "total_valid_event_count": 8,
                    "median_drop_multiple": 1.1531346591170317,
                    "median_rebound_ratio": 0.5,
                }

        executor._analyzer = _Analyzer()
        executor._exchange_now_ms = lambda: int((task.t0_time - timedelta(seconds=29)).timestamp() * 1000)

        async def fake_sleep(_seconds):
            return None

        with patch("executor.lc_executor.asyncio.sleep", new=fake_sleep):
            await executor._run_phase_1_analysis()

        analysis_log = next(message for _level, message in seen if message.startswith("Analysis Complete:"))
        assert "source=all" in analysis_log
        assert "symbol_events=1" in analysis_log
        assert "selected_events=8" in analysis_log
        assert "funding=2.000%" in analysis_log
        assert "drop_multiple=1.1531x" in analysis_log
        assert "expected_drop=2.306%" in analysis_log

    asyncio.run(scenario())


def test_lc_executor_execute_skips_if_channels_not_ready_by_placement_deadline():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.trading_channel_ready = False
        exchange.market_trades_connected = False
        exchange.diff_depth_connected = False
        task = _make_task(
            t0_time=datetime.now(timezone.utc) + timedelta(milliseconds=80),
            lc_test_mode=True,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        called = {"ladder": False}

        async def fake_phase_1():
            executor._analysis_result = {
                "event_count": 0,
                "confidence": "none",
                "history_source": "symbol",
                "median_drop_multiple": 1.0,
                "median_rebound_ratio": 0.5,
            }

        async def fake_ladder():
            called["ladder"] = True

        async def fake_start_market_trade_feed():
            executor._market_trade_feed_active = True

        async def fake_start_depth_feed():
            executor._depth_feed_active = True
            executor._local_orderbook = object()

        executor._run_phase_1_analysis = fake_phase_1
        executor._run_phase_3_ladder_placement = fake_ladder
        executor._start_market_trade_feed = fake_start_market_trade_feed
        executor._start_depth_feed = fake_start_depth_feed

        record = await executor.execute()

        assert called["ladder"] is False
        assert record.status == TradeStatus.NO_TRADE.value
        assert record.note.startswith("Connectivity gate:")
        assert "trading_channel=False" in record.note
        assert "market_ws=False" in record.note
        assert "depth_ws=False" in record.note

    asyncio.run(scenario())


def test_lc_executor_warmup_logs_readiness_diagnostics_on_deadline_miss():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.trading_channel_ready = True
        exchange.market_trades_connected = True
        exchange.diff_depth_connected = True
        setattr(exchange, "_rest_blocked_until_ms", 9999999999999)
        task = _make_task(
            t0_time=datetime.now(timezone.utc) + timedelta(milliseconds=80),
            lc_test_mode=True,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        seen = []
        executor._log_nowait = lambda message, level="INFO": seen.append((level, message))

        async def fake_phase_1():
            executor._analysis_result = {
                "event_count": 0,
                "confidence": "none",
                "history_source": "symbol",
                "median_drop_multiple": 1.0,
                "median_rebound_ratio": 0.5,
            }

        async def fake_start_market_trade_feed():
            executor._market_trade_feed_active = True

        async def fake_start_depth_feed():
            executor._depth_feed_active = True

        executor._run_phase_1_analysis = fake_phase_1
        executor._start_market_trade_feed = fake_start_market_trade_feed
        executor._start_depth_feed = fake_start_depth_feed

        record = await executor.execute()

        assert record.status == TradeStatus.NO_TRADE.value
        assert record.note.startswith("Connectivity gate:")
        warmup_warning = next(message for level, message in seen if "Warmup deadline missed:" in message)
        assert "local_orderbook=False" in warmup_warning
        assert "rest_blocked=True" in warmup_warning

    asyncio.run(scenario())


def test_lc_executor_retries_missing_warmup_channels_until_ready():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.trading_channel_ready = False
        exchange.market_trades_connected = False
        exchange.diff_depth_connected = False
        task = _make_task()
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        attempts = {"prepare": 0, "market": 0, "depth": 0}
        current_ms = {"value": 0}
        original_sleep = asyncio.sleep

        async def fake_prepare(symbol: str):
            attempts["prepare"] += 1
            if attempts["prepare"] >= 2:
                exchange.trading_channel_ready = True

        async def fake_start_market_trade_feed():
            attempts["market"] += 1
            executor._market_trade_feed_active = True
            if attempts["market"] >= 2:
                exchange.market_trades_connected = True

        async def fake_start_depth_feed():
            attempts["depth"] += 1
            executor._depth_feed_active = True
            executor._local_orderbook = object()
            if attempts["depth"] >= 2:
                exchange.diff_depth_connected = True

        def fake_now_ms():
            return current_ms["value"]

        async def fake_sleep(seconds):
            current_ms["value"] += max(int(seconds * 1000), 1)
            await original_sleep(0)

        exchange.prepare_trading_channel = fake_prepare
        executor._start_market_trade_feed = fake_start_market_trade_feed
        executor._start_depth_feed = fake_start_depth_feed
        executor._exchange_now_ms = fake_now_ms

        with patch("executor.lc_executor.asyncio.sleep", new=fake_sleep):
            ready = await executor._wait_for_execution_readiness(deadline_ms=5000)

        assert ready is True
        assert attempts == {"prepare": 2, "market": 2, "depth": 2}

    asyncio.run(scenario())


def test_lc_executor_infers_shadow_fills_from_tape_once_per_order():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task()
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._ladder_orders = [
            LadderOrderState(price=98.8, quantity=0.2),
            LadderOrderState(price=98.0, quantity=0.5),
        ]
        executor._trade_record = executor._trade_record or None

        await executor._on_market_trade({"price": 98.8, "timestamp": 1, "side": "Sell"})
        await executor._on_market_trade({"price": 98.8, "timestamp": 2, "side": "Sell"})
        await executor._on_market_trade({"price": 97.9, "timestamp": 3, "side": "Sell"})

        assert executor._ladder_orders[0].inferred_filled is True
        assert executor._ladder_orders[1].inferred_filled is True
        assert executor._shadow.inferred_qty == 0.7
        assert executor._shadow.vwap == pytest.approx(98.22857142857143)
        assert executor._last_tape_price == 97.9

    asyncio.run(scenario())


def test_lc_executor_reconciliation_marks_no_trade_when_exchange_has_no_position():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.exposure = {"position_qty": 0.0, "entry_price": 0.0}
        task = _make_task(lc_test_mode=False)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._trade_record = executor._trade_record or None
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )

        await executor._run_phase_5_reconciliation()

        assert exchange.cancelled_symbols == ["BTCUSDT"]
        assert executor._shadow_position_qty == 0.0
        assert executor._trade_record.status == TradeStatus.NO_TRADE.value

    asyncio.run(scenario())


def test_lc_executor_reconciliation_adopts_exchange_position_on_mismatch():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.exposure = {"position_qty": 0.6, "entry_price": 97.5}
        task = _make_task(lc_test_mode=False)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._shadow.inferred_qty = 0.2
        executor._shadow.inferred_value = 19.76

        await executor._run_phase_5_reconciliation()

        assert executor._shadow_position_qty == 0.6
        assert executor._shadow.confirmed_qty == 0.6
        assert executor._shadow.confirmed_entry_price == 97.5

    asyncio.run(scenario())


def test_lc_executor_starts_and_stops_market_trade_feed():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task()
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())

        await executor._start_market_trade_feed()
        await executor._stop_market_trade_feed()

        assert exchange.market_trade_connects == ["BTCUSDT"]
        assert exchange.market_trade_disconnects == ["BTCUSDT"]

    asyncio.run(scenario())


def test_lc_executor_management_preserves_no_trade_status():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task()
        seen_states = []

        async def status_cb(_task_id, status):
            seen_states.append(status["state"])

        executor = LiquidityCatchExecutor(
            task=task,
            exchange=exchange,
            db=object(),
            status_callback=status_cb,
        )
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.NO_TRADE.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._shadow_position_qty = 0.0

        await executor._run_phase_6_management()
        await asyncio.sleep(0)

        assert executor._trade_record.status == TradeStatus.NO_TRADE.value
        assert seen_states == [TaskState.DONE.value]

    asyncio.run(scenario())


def test_lc_executor_starts_and_stops_diff_depth_feed():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.diff_depth_connected = False
        task = _make_task()
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._last_tape_price = 100.0

        await executor._start_depth_feed()
        await exchange.diff_depth_callback({
            "e": "depthUpdate",
            "pu": 100,
            "u": 101,
            "b": [],
            "a": [],
        })
        await executor._stop_depth_feed()

        assert exchange.diff_depth_connects == ["BTCUSDT"]
        assert exchange.diff_depth_disconnects == ["BTCUSDT"]
        assert executor._heatmap_best_zone is not None
        assert executor._heatmap_best_zone["quality"] == "strong"

    asyncio.run(scenario())


def test_lc_executor_sequence_break_triggers_single_depth_resync():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.diff_depth_connected = False
        exchange.depth_snapshot_delay_s = 0.05
        task = _make_task()
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._last_tape_price = 100.0

        start_task = asyncio.create_task(executor._start_depth_feed())
        await asyncio.sleep(0)
        await exchange.diff_depth_callback({
            "U": 101,
            "u": 101,
            "pu": 100,
            "b": [["99.8", "5.0"]],
            "a": [],
        })
        await start_task

        assert exchange.depth_snapshot_calls == 1

        await exchange.diff_depth_callback({
            "U": 200,
            "u": 201,
            "pu": 199,
            "b": [],
            "a": [],
        })
        await exchange.diff_depth_callback({
            "U": 202,
            "u": 203,
            "pu": 201,
            "b": [],
            "a": [],
        })
        await asyncio.sleep(1.1)

        assert exchange.depth_snapshot_calls == 2

        await executor._stop_depth_feed()

    asyncio.run(scenario())


def test_lc_executor_bootstrap_ignores_stale_buffered_depth_events_before_bridge():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.diff_depth_connected = False
        exchange.depth_snapshot_delay_s = 0.05
        task = _make_task()
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._last_tape_price = 100.0

        start_task = asyncio.create_task(executor._start_depth_feed())
        await asyncio.sleep(0)

        await exchange.diff_depth_callback({
            "U": 95,
            "u": 99,
            "pu": 94,
            "b": [["99.9", "2.0"]],
            "a": [],
        })
        await exchange.diff_depth_callback({
            "U": 100,
            "u": 101,
            "pu": 99,
            "b": [["99.8", "5.0"]],
            "a": [],
        })

        await start_task

        assert exchange.depth_snapshot_calls == 1
        assert executor._local_orderbook is not None
        assert executor._local_orderbook.last_update_id == 101
        assert 99.8 in executor._local_orderbook.bids

        await executor._stop_depth_feed()

    asyncio.run(scenario())


def test_lc_executor_prefers_strong_heatmap_zone_for_ladder_placement():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(
            lc_ladder_count=2,
            lc_ladder_weights=[0.35, 0.65],
            lc_zone_width_pct=0.5,
            lc_test_mode=False,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {"median_drop_multiple": 0.8}
        executor._heatmap_best_zone = {
            "price_top": 98.4,
            "price_bottom": 98.2,
            "center_price": 98.3,
            "quality": "strong",
            "score": 12.0,
        }

        await executor._run_phase_3_ladder_placement()

        prices = [row["price"] for row in exchange.placed_orders]

        assert prices == [98.4, 98.2]

    asyncio.run(scenario())


def test_lc_executor_management_closes_position_on_take_profit():
    async def scenario():
        exchange = _FakeLcExchange(mark_price_sequence=[100.7])
        exchange.exposure = {"position_qty": 0.6, "entry_price": 100.0}
        task = _make_task(lc_test_mode=False)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {
            "median_drop_multiple": 0.8,
            "median_rebound_ratio": 0.5,
        }
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._shadow_position_qty = 0.6

        await executor._run_phase_6_management()

        assert exchange.market_close_calls == [{
            "symbol": "BTCUSDT",
            "side": "SELL",
            "quantity": 0.6,
        }]
        assert executor._trade_record.status == TradeStatus.SUCCESS.value

    asyncio.run(scenario())


def test_lc_executor_management_uses_trailing_profit_protection():
    async def scenario():
        exchange = _FakeLcExchange(mark_price_sequence=[101.5, 101.1, 100.0])
        exchange.exposure = {"position_qty": 0.6, "entry_price": 100.0}
        task = _make_task(lc_test_mode=False)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {
            "median_drop_multiple": 0.8,
            "median_rebound_ratio": 0.5,
        }
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._shadow_position_qty = 0.6
        setattr(task, "lc_take_profit_factor", 2.0)
        setattr(task, "lc_profit_lock", 0.2)

        await executor._run_phase_6_management()

        assert exchange.market_close_calls == [{
            "symbol": "BTCUSDT",
            "side": "SELL",
            "quantity": 0.6,
        }]
        assert exchange.mark_price_requests == 2
        assert executor._trade_record.status == TradeStatus.SUCCESS.value

    asyncio.run(scenario())


def test_l1_executor_management_ignores_trailing_and_closes_on_timeout(monkeypatch):
    async def scenario():
        fake_clock = {"now": 0.0}

        def fake_time():
            return fake_clock["now"]

        async def fake_sleep(seconds):
            fake_clock["now"] += float(seconds)

        monkeypatch.setattr("executor.lc_executor.time.time", fake_time)
        monkeypatch.setattr("executor.lc_executor.asyncio.sleep", fake_sleep)

        exchange = _FakeLcExchange(mark_price_sequence=[101.5, 101.1, 101.1, 101.1])
        exchange.exposure = {"position_qty": 0.6, "entry_price": 100.0}
        task = _make_task(
            strategy=EntryStrategy.LIQUIDITY_CATCH_SIMPLE,
            lc_stop_loss_pct=0.01,
            lc_take_profit_factor=2.0,
            lc_profit_lock=0.2,
            lc_management_timeout_s=0.5,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {
            "median_drop_multiple": 0.8,
            "median_rebound_ratio": 0.5,
        }
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._shadow_position_qty = 0.6

        await executor._run_phase_6_management()

        assert exchange.market_close_calls == [{
            "symbol": "BTCUSDT",
            "side": "SELL",
            "quantity": 0.6,
        }]
        assert exchange.mark_price_requests >= 3
        assert executor._trade_record.status == TradeStatus.SUCCESS.value

    asyncio.run(scenario())


def test_l1_executor_management_closes_on_take_profit():
    async def scenario():
        exchange = _FakeLcExchange(mark_price_sequence=[100.7])
        exchange.exposure = {"position_qty": 0.6, "entry_price": 100.0}
        task = _make_task(
            strategy=EntryStrategy.LIQUIDITY_CATCH_SIMPLE,
            lc_stop_loss_pct=0.01,
            lc_take_profit_factor=0.8,
            lc_management_timeout_s=3.0,
        )
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {
            "median_drop_multiple": 0.8,
            "median_rebound_ratio": 0.5,
        }
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._shadow_position_qty = 0.6

        await executor._run_phase_6_management()

        assert exchange.market_close_calls == [{
            "symbol": "BTCUSDT",
            "side": "SELL",
            "quantity": 0.6,
        }]
        assert exchange.mark_price_requests == 1
        assert executor._trade_record.close_price == 100.7
        assert executor._trade_record.status == TradeStatus.SUCCESS.value

    asyncio.run(scenario())


def test_lc_executor_status_payload_includes_lc_analysis_fields():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task()
        seen = []

        async def status_cb(_task_id, status):
            seen.append(status)

        executor = LiquidityCatchExecutor(
            task=task,
            exchange=exchange,
            db=object(),
            status_callback=status_cb,
        )
        executor._analysis_result = {
            "event_count": 3,
            "confidence": "high",
            "history_source": "symbol",
            "median_drop_multiple": 0.8,
            "median_rebound_ratio": 0.5,
        }
        executor._heatmap_best_zone = {
            "price_top": 98.4,
            "price_bottom": 98.2,
            "quality": "strong",
            "score": 12.0,
        }
        executor._last_tape_price = 100.0

        executor._set_state(TaskState.HEATMAP)
        await asyncio.sleep(0)

        payload = seen[-1]
        assert payload["state"] == "HEATMAP"
        assert payload["lc_analysis"]["event_count"] == 3
        assert payload["lc_analysis"]["confidence"] == "high"
        assert payload["lc_analysis"]["median_drop"] == 0.8
        assert payload["lc_analysis"]["median_rebound"] == 0.5
        assert payload["lc_analysis"]["heatmap_quality"] == "strong"
        assert payload["lc_analysis"]["heatmap_score"] == 12.0
        assert payload["lc_analysis"]["flush_zone_top"] == 98.4
        assert payload["lc_analysis"]["flush_zone_bottom"] == 98.2
        assert payload["lc_analysis"]["flush_zone"] == "98.40 - 98.20"

    asyncio.run(scenario())


def test_lc_executor_qualification_skips_without_history_or_heatmap():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(lc_test_mode=False)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._analysis_result = {
            "event_count": 0,
            "confidence": "none",
            "history_source": "symbol",
            "median_drop_multiple": 0.8,
            "median_rebound_ratio": 0.5,
        }
        executor._heatmap_best_zone = {
            "price_top": 98.4,
            "price_bottom": 98.2,
            "quality": "weak",
            "score": 2.0,
        }

        should_trade = await executor._run_phase_qualification()

        assert should_trade is False
        assert executor._trade_record.status == TradeStatus.NO_TRADE.value
        assert executor._task.state == TaskState.DONE
        assert executor._build_lc_analysis_payload()["decision"] == "skip"

    asyncio.run(scenario())


def test_lc_executor_qualification_forces_trade_in_test_mode():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(lc_test_mode=True)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._analysis_result = {
            "event_count": 0,
            "confidence": "none",
            "history_source": "symbol",
            "median_drop_multiple": 0.8,
            "median_rebound_ratio": 0.5,
        }

        should_trade = await executor._run_phase_qualification()

        assert should_trade is True
        assert executor._task.state == TaskState.HEATMAP
        assert executor._build_lc_analysis_payload()["decision"] == "forced"

    asyncio.run(scenario())


def test_lc_executor_reconciliation_uses_real_exchange_state_in_test_mode():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.exposure = {"position_qty": 0.6, "entry_price": 97.5}
        task = _make_task(lc_test_mode=True)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )

        await executor._run_phase_5_reconciliation()

        assert executor._shadow_position_qty == 0.6
        assert executor._shadow.confirmed_entry_price == 97.5

    asyncio.run(scenario())


def test_lc_executor_management_closes_real_position_in_test_mode():
    async def scenario():
        exchange = _FakeLcExchange(mark_price_sequence=[100.7])
        exchange.exposure = {"position_qty": 0.6, "entry_price": 100.0}
        task = _make_task(lc_test_mode=True)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {
            "median_drop_multiple": 0.8,
            "median_rebound_ratio": 0.5,
        }
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._shadow_position_qty = 0.6

        await executor._run_phase_6_management()

        assert exchange.market_close_calls == [{
            "symbol": "BTCUSDT",
            "side": "SELL",
            "quantity": 0.6,
        }]

    asyncio.run(scenario())


def test_lc_executor_execute_stops_before_ladder_when_qualification_skips():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(lc_test_mode=False)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        called = {"ladder": False, "blackout": False}

        async def fake_phase_1():
            executor._analysis_result = {
                "event_count": 0,
                "confidence": "none",
                "history_source": "symbol",
                "median_drop_multiple": 0.8,
                "median_rebound_ratio": 0.5,
            }

        async def fake_phase_2():
            return

        async def fake_ladder():
            called["ladder"] = True

        async def fake_blackout():
            called["blackout"] = True

        executor._run_phase_1_analysis = fake_phase_1
        executor._run_phase_2_warmup = fake_phase_2
        executor._run_phase_3_ladder_placement = fake_ladder
        executor._run_phase_4_blackout = fake_blackout

        record = await executor.execute()

        assert called["ladder"] is False
        assert called["blackout"] is False
        assert record.status == TradeStatus.NO_TRADE.value

    asyncio.run(scenario())


def test_lc_executor_blackout_trade_transition_moves_from_waiting_fill_to_blackout():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task()
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._ladder_orders = [LadderOrderState(price=98.8, quantity=0.2)]
        executor._set_state(TaskState.WAITING_FILL)

        await executor._on_market_trade({"price": 98.7, "timestamp": 1, "side": "Sell"})

        assert executor._task.state == TaskState.BLACKOUT
        assert executor._shadow.inferred_qty == 0.2

    asyncio.run(scenario())


def test_lc_executor_blackout_attempts_emergency_stop_once_on_tape_breach():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        task = _make_task(lc_stop_loss_pct=0.02, lc_test_mode=False)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._ladder_orders = [LadderOrderState(price=100.0, quantity=0.5)]
        executor._set_state(TaskState.WAITING_FILL)

        await executor._on_market_trade({"price": 100.0, "timestamp": 1, "side": "Sell"})
        await executor._on_market_trade({"price": 97.9, "timestamp": 2, "side": "Sell"})
        await executor._on_market_trade({"price": 97.5, "timestamp": 3, "side": "Sell"})

        assert exchange.market_close_calls == [{
            "symbol": "BTCUSDT",
            "side": "SELL",
            "quantity": 0.5,
        }]

    asyncio.run(scenario())


def test_lc_executor_reconciliation_preserves_failed_status_after_blackout_stop():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.exposure = {"position_qty": 0.0, "entry_price": 0.0}
        task = _make_task(lc_test_mode=False)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._shadow.inferred_qty = 0.5
        executor._blackout_emergency_close_sent = True

        await executor._run_phase_5_reconciliation()
        await executor._run_phase_6_management()

        assert executor._trade_record.status == TradeStatus.FAILED.value

    asyncio.run(scenario())


def test_lc_executor_post_trade_cleanup_aggregates_income_history():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.income_rows = [
            {"incomeType": "REALIZED_PNL", "income": "12.5"},
            {"incomeType": "COMMISSION", "income": "-0.8"},
            {"incomeType": "FUNDING_FEE", "income": "1.2"},
        ]
        exchange.exposure = {"position_qty": 0.0, "entry_price": 0.0}
        task = _make_task(lc_test_mode=False, lc_income_wait_s=0, lc_safety_wait_s=0)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.SUCCESS.value,
            t0_time=task.t0_time.isoformat(),
        )

        await executor._run_phase_7_post_trade_cleanup()

        assert executor._trade_record.pnl == 12.5
        assert executor._trade_record.fee == -0.8
        assert executor._trade_record.funding_paid == 1.2
        assert exchange.income_calls
        assert exchange.cancelled_symbols == ["BTCUSDT"]

    asyncio.run(scenario())


def test_lc_executor_post_trade_cleanup_flattens_residual_exposure():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.exposure = {"position_qty": 0.25, "entry_price": 100.0}
        task = _make_task(lc_test_mode=False, lc_income_wait_s=0, lc_safety_wait_s=0)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.SUCCESS.value,
            t0_time=task.t0_time.isoformat(),
        )

        await executor._run_phase_7_post_trade_cleanup()

        assert exchange.market_close_calls == [{
            "symbol": "BTCUSDT",
            "side": "SELL",
            "quantity": 0.25,
        }]
        assert executor._trade_record.status == TradeStatus.FAILED.value

    asyncio.run(scenario())


def test_lc_executor_post_trade_cleanup_logs_all_done_after_order_and_position_verification():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.exposure = [
            {"open_orders_count": 1, "position_qty": 0.0, "entry_price": 0.0},
            {"open_orders_count": 0, "position_qty": 0.0, "entry_price": 0.0},
        ]
        task = _make_task(lc_test_mode=False, lc_income_wait_s=0, lc_safety_wait_s=0)
        seen = []

        async def log_cb(message, level):
            seen.append((level, message))

        executor = LiquidityCatchExecutor(
            task=task,
            exchange=exchange,
            db=object(),
            log_callback=log_cb,
        )
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.NO_TRADE.value,
            t0_time=task.t0_time.isoformat(),
        )

        await executor._run_phase_7_post_trade_cleanup()
        await asyncio.sleep(0)

        assert exchange.cancelled_symbols == ["BTCUSDT", "BTCUSDT"]
        assert any("Post-trade cleanup check: open_orders=1 position_qty=0.000000" in msg for _, msg in seen)
        assert any("Post-trade cleanup: ALL DONE" in msg for _, msg in seen)
        assert getattr(executor._trade_record, "_post_trade_reconciled") is True

    asyncio.run(scenario())


def test_l1_post_trade_cleanup_uses_same_all_done_verification():
    async def scenario():
        exchange = _FakeLcExchange(mark_price=100.0)
        exchange.exposure = {"open_orders_count": 0, "position_qty": 0.0, "entry_price": 0.0}
        task = _make_task(
            strategy=EntryStrategy.LIQUIDITY_CATCH_SIMPLE,
            lc_test_mode=False,
            lc_income_wait_s=0,
            lc_safety_wait_s=0,
        )
        seen = []

        async def log_cb(message, level):
            seen.append(message)

        executor = LiquidityCatchExecutor(
            task=task,
            exchange=exchange,
            db=object(),
            log_callback=log_cb,
        )
        from storage.models import TradeRecord
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.NO_TRADE.value,
            t0_time=task.t0_time.isoformat(),
        )

        await executor._run_phase_7_post_trade_cleanup()
        await asyncio.sleep(0)

        assert exchange.cancelled_symbols == ["BTCUSDT"]
        assert any("Post-trade cleanup: ALL DONE" in msg for msg in seen)

    asyncio.run(scenario())
