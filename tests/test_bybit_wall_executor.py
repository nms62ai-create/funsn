import asyncio
from datetime import datetime, timezone

from executor.bybit_wall_executor import BybitWallExecutor
from storage.models import EntryStrategy, OrderBookDepthSnapshot, OrderResult, TradeTask


class _FakeExchange:
    def __init__(self):
        self.depth_connected = []
        self.trade_connected = []
        self.prepare_calls = []
        self.ioc_orders = []
        self.limit_orders = []
        self.cancel_all_calls = []
        self.closes = []
        self.emergency_flatten_calls = []

    async def prepare_trading_channel(self, symbol):
        self.prepare_calls.append(symbol)

    async def connect_orderbook_depth(self, symbol, callback, depth=50, on_disconnect=None):
        self.depth_connected.append((symbol, depth))

    async def disconnect_orderbook_depth(self, symbol, depth=50):
        return None

    async def connect_market_trades(self, symbol, callback, on_disconnect=None):
        self.trade_connected.append(symbol)

    async def disconnect_market_trades(self, symbol):
        return None

    async def place_ioc_limit_order(self, symbol, side, price, quantity):
        self.ioc_orders.append((symbol, side, price, quantity))
        return OrderResult(
            order_id="entry-1",
            status="FILLED",
            filled_price=price,
            filled_qty=quantity,
        )

    async def get_order_status(self, symbol, order_id):
        return OrderResult(
            order_id=order_id,
            status="FILLED",
            filled_price=100.0,
            filled_qty=1.0,
        )

    async def place_limit_order(
        self,
        symbol,
        side,
        price,
        quantity,
        time_in_force="GTC",
        reduce_only=False,
    ):
        self.limit_orders.append((symbol, side, price, quantity, time_in_force, reduce_only))
        return OrderResult(
            order_id="tp-1",
            status="NEW",
            client_order_id="tp-client-1",
        )

    async def cancel_all_orders(self, symbol):
        self.cancel_all_calls.append(symbol)
        return True

    async def market_close(self, symbol, side, quantity, suppress_reduceonly_reject_log=False):
        self.closes.append((symbol, side, quantity))
        return OrderResult(
            order_id="close-1",
            status="FILLED",
            filled_price=101.0,
            filled_qty=quantity,
        )

    async def emergency_flatten(self, symbol_quantities=None):
        self.emergency_flatten_calls.append(symbol_quantities or {})
        return {"cancelled_symbols": 1, "closed_positions": 1, "errors": []}


class _SlowEntryExchange(_FakeExchange):
    async def place_ioc_limit_order(self, symbol, side, price, quantity):
        await asyncio.sleep(0.2)
        self.ioc_orders.append((symbol, side, price, quantity))
        return OrderResult(
            order_id="late-entry",
            status="FILLED",
            filled_price=price,
            filled_qty=quantity,
        )


class _SlowStatusExchange(_FakeExchange):
    async def place_ioc_limit_order(self, symbol, side, price, quantity):
        self.ioc_orders.append((symbol, side, price, quantity))
        return OrderResult(
            order_id="pending-entry",
            status="NEW",
        )

    async def get_order_status(self, symbol, order_id):
        await asyncio.sleep(1.0)
        return OrderResult(
            order_id=order_id,
            status="FILLED",
            filled_price=100.0,
            filled_qty=1.0,
        )


class _InstantRoundTripExecutor(BybitWallExecutor):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.now_ms = self._t0_ms

    def _now_ms(self):
        return self.now_ms

    async def _wait_until_ms(self, target_ms):
        self.now_ms = max(self.now_ms, target_ms)

    async def _start_streams(self):
        self._latest_depth = _depth([(99.95, 30.0)], [(100.0, 1.0)])

    async def _stop_streams(self):
        return None

    async def _try_entry(self, snapshot):
        self._entry_submitted = True
        self._entry_order = OrderResult(
            order_id="entry-1",
            status="FILLED",
            filled_price=100.0,
            filled_qty=1.0,
        )
        self._trade_record = self._new_record(status="FAILED")
        self._trade_record.entry_price = 100.0
        self._trade_record.quantity = 1.0
        self._exit_order = OrderResult(
            order_id="exit-1",
            status="FILLED",
            filled_price=101.0,
            filled_qty=1.0,
        )
        self._trade_record.close_price = 101.0
        self._trade_record.status = "SUCCESS"
        self._position = None
        self.now_ms = self._t0_ms + int(getattr(self._task, "wall_entry_window_ms", 250) or 250) + 1


class _GuardBridge:
    def __init__(self, reason=None):
        self.reason = reason
        self.books = []
        self.trades = []

    def on_book(self, snapshot):
        self.books.append(snapshot)

    def on_trade(self, event):
        self.trades.append(event)

    def state(self, symbol):
        return {"mode": "guard", "enabled": True}

    def exit_guard(self, symbol, context=None):
        return self.reason


def _task(**kwargs):
    defaults = {
        "id": "task-w",
        "exchange": "bybit",
        "symbol": "BTCUSDT",
        "t0_time": datetime.fromtimestamp(1000.0, tz=timezone.utc),
        "quantity": 1.0,
        "funding_rate": 0.01,
        "strategy": EntryStrategy.BYBIT_WALL_LONG,
        "leverage": 5,
    }
    defaults.update(kwargs)
    return TradeTask(**defaults)


def _depth(bids, asks, timestamp=1_000_000):
    return OrderBookDepthSnapshot(
        symbol="BTCUSDT",
        bids=bids,
        asks=asks,
        timestamp=timestamp,
        depth=50,
    )


def test_stream_start_is_baseline_window_before_t0():
    task = _task(wall_baseline_seconds=20.0)
    executor = BybitWallExecutor(task=task, exchange=_FakeExchange(), db=object())

    assert executor.stream_start_ms == 980_000


def test_start_streams_prepares_trading_channel():
    async def scenario():
        exchange = _FakeExchange()
        executor = BybitWallExecutor(task=_task(), exchange=exchange, db=object())

        await executor._start_streams()

        assert exchange.depth_connected == [("BTCUSDT", 50)]
        assert exchange.trade_connected == ["BTCUSDT"]
        assert exchange.prepare_calls == ["BTCUSDT"]

    asyncio.run(scenario())


def test_does_not_enter_before_t0(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 999.900)
        exchange = _FakeExchange()
        executor = BybitWallExecutor(task=_task(), exchange=exchange, db=object())
        executor.detector.add_baseline_snapshot(_depth([(99.8, 10.0)], [(100.2, 1.0)]))

        await executor.on_depth(_depth([(99.5, 30.0)], [(100.1, 1.0)]))

        assert exchange.ioc_orders == []

    asyncio.run(scenario())


def test_enters_with_ioc_buy_inside_entry_window(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 1000.100)
        exchange = _FakeExchange()
        executor = BybitWallExecutor(task=_task(), exchange=exchange, db=object())
        executor.detector.add_baseline_snapshot(_depth([(99.8, 10.0)], [(100.2, 1.0)]))

        await executor.on_depth(_depth([(99.95, 30.0)], [(100.0, 1.0)], timestamp=1_000_350))

        assert exchange.ioc_orders == [("BTCUSDT", "BUY", 100.03, 1.0)]
        assert executor.in_position is True

    asyncio.run(scenario())


def test_places_reduce_only_take_profit_at_upper_wall_after_entry(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 1000.100)
        exchange = _FakeExchange()
        executor = BybitWallExecutor(task=_task(), exchange=exchange, db=object())
        executor.detector.add_baseline_snapshot(_depth(
            [(99.8, 10.0)],
            [(100.2, 10.0), (100.5, 10.0)],
        ))

        await executor.on_depth(_depth(
            [(99.95, 30.0)],
            [(100.0, 1.0), (100.4, 30.0)],
            timestamp=1_000_350,
        ))

        assert exchange.limit_orders == [
            ("BTCUSDT", "SELL", 100.39, 1.0, "GTC", True)
        ]

    asyncio.run(scenario())


def test_entry_submit_times_out_inside_entry_window(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 1000.350)
        logs = []

        async def log_callback(message, level):
            logs.append((level, message))

        exchange = _SlowEntryExchange()
        executor = BybitWallExecutor(
            task=_task(wall_entry_window_ms=400),
            exchange=exchange,
            db=object(),
            log_callback=log_callback,
        )
        executor.detector.add_baseline_snapshot(_depth([(99.8, 10.0)], [(100.2, 1.0)]))

        await executor.on_depth(_depth(
            [(99.95, 30.0)],
            [(100.0, 1.0)],
            timestamp=1_000_350,
        ))

        assert exchange.ioc_orders == []
        assert executor.in_position is False
        assert exchange.emergency_flatten_calls == [{"BTCUSDT": 1.0}]
        assert executor.trade_record.status == "FAILED"
        assert "entry submit timeout" in executor.trade_record.note
        assert any("W_ENTRY_TIMEOUT" in message for _level, message in logs)
        assert any("W_SAFETY_FLATTEN" in message for _level, message in logs)

    asyncio.run(scenario())


def test_entry_status_resolution_timeout_triggers_safety_flatten(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 1000.100)
        logs = []

        async def log_callback(message, level):
            logs.append((level, message))

        exchange = _SlowStatusExchange()
        executor = BybitWallExecutor(
            task=_task(wall_entry_window_ms=500),
            exchange=exchange,
            db=object(),
            log_callback=log_callback,
        )
        executor.detector.add_baseline_snapshot(_depth([(99.8, 10.0)], [(100.2, 1.0)]))

        started = asyncio.get_running_loop().time()
        await executor.on_depth(_depth(
            [(99.95, 30.0)],
            [(100.0, 1.0)],
            timestamp=1_000_100,
        ))
        elapsed = asyncio.get_running_loop().time() - started

        assert elapsed < 0.6
        assert exchange.emergency_flatten_calls == [{"BTCUSDT": 1.0}]
        assert executor.in_position is False
        assert executor.trade_record.status == "FAILED"
        assert "entry status timeout" in executor.trade_record.note
        assert any("W_ENTRY_STATUS_TIMEOUT" in message for _level, message in logs)

    asyncio.run(scenario())


def test_concurrent_entry_attempts_submit_only_one_order(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 1000.100)
        exchange = _FakeExchange()
        executor = BybitWallExecutor(task=_task(), exchange=exchange, db=object())
        executor.detector.add_baseline_snapshot(_depth([(99.8, 10.0)], [(100.2, 1.0)]))

        async def slow_baseline_log():
            await asyncio.sleep(0.01)

        executor._log_baseline_once = slow_baseline_log
        snapshot = _depth([(99.95, 30.0)], [(100.0, 1.0)], timestamp=1_000_350)

        await asyncio.gather(
            executor._try_entry(snapshot),
            executor._try_entry(snapshot),
        )

        assert exchange.ioc_orders == [("BTCUSDT", "BUY", 100.03, 1.0)]

    asyncio.run(scenario())


def test_execute_keeps_fast_round_trip_from_being_reported_no_trade():
    async def scenario():
        executor = _InstantRoundTripExecutor(
            task=_task(),
            exchange=_FakeExchange(),
            db=object(),
        )

        record = await executor.execute()

        assert record.status == "SUCCESS"
        assert record.entry_price == 100.0
        assert record.close_price == 101.0

    asyncio.run(scenario())


def test_does_not_enter_after_entry_window(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 1000.300)
        exchange = _FakeExchange()
        executor = BybitWallExecutor(task=_task(), exchange=exchange, db=object())
        executor.detector.add_baseline_snapshot(_depth([(99.8, 10.0)], [(100.2, 1.0)]))

        await executor.on_depth(_depth([(99.5, 30.0)], [(100.0, 1.0)]))

        assert exchange.ioc_orders == []

    asyncio.run(scenario())


def test_logs_entry_reject_reason_when_wall_is_too_small(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 1000.100)
        logs = []

        async def log_callback(message, level):
            logs.append((level, message))

        exchange = _FakeExchange()
        executor = BybitWallExecutor(
            task=_task(),
            exchange=exchange,
            db=object(),
            log_callback=log_callback,
        )
        executor.detector.add_baseline_snapshot(_depth([(99.8, 10.0)], [(100.2, 1.0)]))

        await executor.on_depth(_depth([(99.5, 20.0)], [(100.0, 1.0)]))

        assert exchange.ioc_orders == []
        assert any("W_ENTRY_REJECT" in message for _level, message in logs)
        assert any("reason=wall_too_small" in message for _level, message in logs)
        assert any("baseline_avg=10" in message for _level, message in logs)
        assert any("mult=2.00" in message for _level, message in logs)
        assert any("required_stop_pct=" in message for _level, message in logs)
        assert any("allowed_stop_pct=" in message for _level, message in logs)

    asyncio.run(scenario())


def test_enters_when_stop_risk_allows_farther_wall(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 1000.100)
        logs = []

        async def log_callback(message, level):
            logs.append((level, message))

        exchange = _FakeExchange()
        executor = BybitWallExecutor(
            task=_task(funding_rate=0.02),
            exchange=exchange,
            db=object(),
            log_callback=log_callback,
        )
        executor.detector.add_baseline_snapshot(_depth([(99.8, 10.0)], [(100.2, 1.0)]))

        await executor.on_depth(_depth([(99.0, 300.0)], [(100.0, 1.0)]))

        assert exchange.ioc_orders == [("BTCUSDT", "BUY", 100.03, 1.0)]
        assert executor.in_position is True
        assert not any("reason=price_not_at_wall" in message for _level, message in logs)

    asyncio.run(scenario())


def test_exits_when_lower_wall_disappears(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 1000.100)
        exchange = _FakeExchange()
        executor = BybitWallExecutor(task=_task(), exchange=exchange, db=object())
        executor.detector.add_baseline_snapshot(_depth([(99.8, 10.0)], [(100.2, 1.0)]))
        await executor.on_depth(_depth([(99.95, 30.0)], [(100.0, 1.0)]))

        await executor.on_depth(_depth([(99.95, 10.0)], [(100.5, 1.0)]))

        assert exchange.cancel_all_calls == ["BTCUSDT"]
        assert exchange.closes == [("BTCUSDT", "SELL", 1.0)]
        assert executor.in_position is False

    asyncio.run(scenario())


def test_guard_mode_exits_on_sdk_flow_reason(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.bybit_wall_executor.time.time", lambda: 1000.100)
        exchange = _FakeExchange()
        executor = BybitWallExecutor(
            task=_task(),
            exchange=exchange,
            db=object(),
            adaptive_bridge=_GuardBridge("sdk_sell_flow_continuation"),
        )
        executor.detector.add_baseline_snapshot(_depth([(99.8, 10.0)], [(100.2, 1.0)]))
        await executor.on_depth(_depth([(99.95, 30.0)], [(100.0, 1.0)]))

        await executor.on_depth(_depth([(99.95, 30.0)], [(100.5, 1.0)]))

        assert exchange.closes == [("BTCUSDT", "SELL", 1.0)]

    asyncio.run(scenario())
