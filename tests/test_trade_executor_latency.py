import asyncio
import time
from datetime import datetime, timedelta, timezone

from executor.trade_executor import TradeExecutor
from storage.models import EntryStrategy, OrderBookSnapshot, OrderResult, TradeTask


class _WarmupExchange:
    def __init__(self):
        self.prewarm_called = 0

    async def set_margin_type(self, symbol: str, margin_type: str):
        return True

    async def set_leverage(self, symbol: str, leverage: int):
        return True

    async def connect_orderbook(self, symbol: str, callback):
        await callback(OrderBookSnapshot(
            best_bid=1.0,
            best_bid_qty=100.0,
            best_ask=1.1,
            best_ask_qty=100.0,
            timestamp=int(datetime.now(timezone.utc).timestamp() * 1000),
        ))

    async def connect_user_data(self, callback):
        return None

    async def prepare_trading_channel(self, symbol: str):
        self.prewarm_called += 1

    async def place_limit_order(self, symbol: str, side: str, price: float, quantity: float):
        return OrderResult(order_id=f"{side.lower()}-1", status="FILLED", filled_price=price, filled_qty=quantity)

    async def cancel_all_orders(self, symbol: str):
        return True

    async def market_close(self, symbol: str, side: str, quantity: float):
        return OrderResult(order_id="m-1", status="FILLED", filled_price=1.0, filled_qty=quantity)

    async def disconnect_orderbook(self, symbol: str):
        return None

    async def disconnect_user_data(self):
        return None


class _ClockSyncExchange(_WarmupExchange):
    def __init__(self):
        super().__init__()
        self.sync_calls = []
        self._offset_ms = 0

    async def sync_time(self):
        self.sync_calls.append(datetime.now(timezone.utc))

    def get_time_offset_ms(self):
        return self._offset_ms

    def get_clock_diagnostics(self):
        return {
            "exchange": "bybit",
            "offset_ms": 0,
            "sync_rtt_ms": 42,
            "server_time_ms": 1700000000000,
        }


class _ClockQualityGateExchange(_WarmupExchange):
    def __init__(self, samples):
        super().__init__()
        self._samples = list(samples)
        self.sync_calls = []
        self._offset_ms = 0
        self._sync_rtt_ms = 0
        self._server_time_ms = 1700000000000
        self.place_calls = 0

    async def sync_time(self):
        self.sync_calls.append(datetime.now(timezone.utc))
        if self._samples:
            offset_ms, sync_rtt_ms = self._samples.pop(0)
            self._offset_ms = offset_ms
            self._sync_rtt_ms = sync_rtt_ms
            self._server_time_ms += 100

    def get_time_offset_ms(self):
        return self._offset_ms

    def get_clock_diagnostics(self):
        return {
            "exchange": "bybit",
            "offset_ms": self._offset_ms,
            "sync_rtt_ms": self._sync_rtt_ms,
            "server_time_ms": self._server_time_ms,
        }

    async def place_limit_order(self, symbol: str, side: str, price: float, quantity: float):
        self.place_calls += 1
        return await super().place_limit_order(symbol, side, price, quantity)


class _ImmediateFillExchange(_WarmupExchange):
    def __init__(self):
        super().__init__()
        self.sell_returned_at = None
        self.buy_called_at = None

    async def place_limit_order(self, symbol: str, side: str, price: float, quantity: float):
        if side == "SELL":
            self.sell_returned_at = time.perf_counter()
            return OrderResult(
                order_id="sell-1",
                status="FILLED",
                filled_price=price,
                filled_qty=quantity,
                client_order_id="sell-client",
            )
        self.buy_called_at = time.perf_counter()
        return OrderResult(
            order_id="buy-1",
            status="FILLED",
            filled_price=price,
            filled_qty=quantity,
            client_order_id="buy-client",
        )


def _build_task(*, task_id="t-latency-helper", t0_time=None) -> TradeTask:
    return TradeTask(
        id=task_id,
        exchange="bybit",
        symbol="BTCUSDT",
        t0_time=t0_time or (datetime.now(timezone.utc) + timedelta(milliseconds=700)),
        quantity=1.0,
        funding_rate=0.01,
        strategy=EntryStrategy.MID_SPREAD,
        leverage=5,
        tick_size=0.01,
    )


def test_trade_executor_strategy_a_uses_manual_ff_and_logs_live_funding_context():
    async def scenario():
        exchange = _ImmediateFillExchange()
        log_lines = []
        task = TradeTask(
            id="t-latency-6",
            exchange="bybit",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc) - timedelta(seconds=1),
            quantity=1.0,
            funding_rate=0.01,
            ff_pct=0.008,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.1,
        )

        async def log_callback(message: str, level: str):
            log_lines.append(message)

        executor = TradeExecutor(
            task=task,
            exchange=exchange,
            log_callback=log_callback,
            entry_funding_rate_lookup=lambda ex, sym: 0.0156,
        )
        record = await executor.execute()
        await asyncio.sleep(0)

        assert record.status == "SUCCESS"
        offset_log = next(line for line in log_lines if "ENTRY_OFFSET_CALC:" in line)
        assert "entry_funding_rate=0.0156" in offset_log
        assert "entry_funding_source=monitor" in offset_log
        assert "ff_pct=0.008" in offset_log
        assert "ff_ticks=" in offset_log

    asyncio.run(scenario())


def test_optimistic_fill_disabled_for_bybit_but_kept_for_binance():
    async def scenario():
        bybit_task = TradeTask(
            id="t-latency-4",
            exchange="bybit",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        bybit_executor = TradeExecutor(task=bybit_task, exchange=_WarmupExchange())
        bybit_executor._bind_submitted_order(
            "SELL",
            OrderResult(order_id="sell-1", status="NEW", client_order_id="sell-client"),
            price=100.0,
        )
        await bybit_executor._on_orderbook(OrderBookSnapshot(
            best_bid=100.0,
            best_bid_qty=10.0,
            best_ask=100.1,
            best_ask_qty=10.0,
            timestamp=int(datetime.now(timezone.utc).timestamp() * 1000),
        ))

        assert bybit_executor._sell_filled.is_set() is False

        binance_task = TradeTask(
            id="t-latency-5",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        binance_executor = TradeExecutor(task=binance_task, exchange=_WarmupExchange())
        binance_executor._bind_submitted_order(
            "SELL",
            OrderResult(order_id="sell-1", status="NEW", client_order_id="sell-client"),
            price=100.0,
        )
        await binance_executor._on_orderbook(OrderBookSnapshot(
            best_bid=100.0,
            best_bid_qty=10.0,
            best_ask=100.1,
            best_ask_qty=10.0,
            timestamp=int(datetime.now(timezone.utc).timestamp() * 1000),
        ))

        assert binance_executor._sell_filled.is_set() is True

    asyncio.run(scenario())


def test_trade_executor_prewarms_trading_channel():
    async def scenario():
        exchange = _WarmupExchange()
        task = TradeTask(
            id="t-latency-1",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc) - timedelta(seconds=1),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )

        executor = TradeExecutor(task=task, exchange=exchange)
        record = await executor.execute()

        assert record.status == "SUCCESS"
        assert exchange.prewarm_called == 1

    asyncio.run(scenario())


def test_trade_executor_reports_warmup_only_when_channel_warmup_starts(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.trade_executor.WARMUP_SECONDS", 0.2)

        exchange = _WarmupExchange()
        statuses = []
        task = TradeTask(
            id="t-latency-warmup-state",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc) + timedelta(seconds=0.8),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )

        async def status_callback(task_id, status):
            statuses.append(status["state"])

        executor = TradeExecutor(task=task, exchange=exchange, status_callback=status_callback)
        run_task = asyncio.create_task(executor.execute())
        await asyncio.sleep(0.1)

        assert "WARMUP" not in statuses

        executor.cancel()
        await run_task

    asyncio.run(scenario())


def test_trade_executor_performs_final_clock_sync_before_t0_not_at_t0():
    async def scenario():
        exchange = _ClockSyncExchange()
        now = datetime.now(timezone.utc)
        log_lines = []

        def fake_info(message: str, *args, **kwargs):
            rendered = message % args if args else message
            log_lines.append((rendered, kwargs.get("extra")))

        task = TradeTask(
            id="t-latency-2",
            exchange="bybit",
            symbol="BTCUSDT",
            t0_time=now + timedelta(seconds=2.2),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )

        import executor.trade_executor as trade_executor_module
        original_logger_info = trade_executor_module.logger.info
        trade_executor_module.logger.info = fake_info
        executor = TradeExecutor(task=task, exchange=exchange)
        try:
            record = await executor.execute()
        finally:
            trade_executor_module.logger.info = original_logger_info

        assert record.status == "SUCCESS"
        assert len(exchange.sync_calls) >= 2
        t0_sync_logs = [extra for message, extra in log_lines if "T0_CLOCK_SYNC" in message]
        assert t0_sync_logs
        t0_sync_time_ms = t0_sync_logs[0]["exchange_time_ms"]
        delta_to_t0 = task.t0_time.timestamp() - (t0_sync_time_ms / 1000)
        assert 1.4 <= delta_to_t0 <= 2.2

    asyncio.run(scenario())


def test_trade_executor_skips_trade_when_final_clock_sync_is_unreliable(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.trade_executor.WARMUP_SECONDS", 0.0)

        exchange = _ClockQualityGateExchange([
            (10, 60),
            (12, 65),
            (40, 180),
            (-15, 150),
            (55, 170),
            (-35, 160),
        ])
        task = TradeTask(
            id="t-latency-clock-gate",
            exchange="bybit",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc) + timedelta(milliseconds=700),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )

        executor = TradeExecutor(task=task, exchange=exchange)
        record = await executor.execute()

        assert record.status == "NO_TRADE"
        assert exchange.place_calls == 0
        assert len(exchange.sync_calls) >= 5

    asyncio.run(scenario())


def test_trade_executor_uses_conservative_safe_offset_from_clock_samples():
    async def scenario():
        exchange = _ClockQualityGateExchange([
            (20, 40),
            (18, 60),
            (35, 120),
            (22, 50),
            (19, 55),
        ])
        executor = TradeExecutor(task=_build_task(task_id="t-latency-safe-offset"), exchange=exchange)

        quality = await executor._run_clock_sync_samples(max_samples=5, spacing_ms=0)

        assert quality["offset_ms"] == 20
        assert quality["safe_offset_ms"] < quality["offset_ms"]

    asyncio.run(scenario())


def test_trade_executor_allows_moderate_clock_jitter_when_safe_offset_is_usable(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.trade_executor.WARMUP_SECONDS", 0.0)

        exchange = _ClockQualityGateExchange([
            (15, 130),
            (18, 150),
            (12, 180),
            (20, 145),
            (17, 155),
        ])
        executor = TradeExecutor(
            task=_build_task(task_id="t-latency-moderate-jitter"),
            exchange=exchange,
        )

        record = await executor.execute()

        assert record.status == "SUCCESS"

    asyncio.run(scenario())


def test_trade_executor_still_rejects_extreme_clock_instability(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.trade_executor.WARMUP_SECONDS", 0.0)

        exchange = _ClockQualityGateExchange([
            (10, 220),
            (90, 320),
            (-110, 280),
            (140, 350),
            (-130, 300),
        ])
        executor = TradeExecutor(
            task=_build_task(task_id="t-latency-extreme-jitter"),
            exchange=exchange,
        )

        record = await executor.execute()

        assert record.status == "NO_TRADE"

    asyncio.run(scenario())


def test_t0_clock_sync_log_includes_safe_timing_fields():
    async def scenario():
        exchange = _ClockSyncExchange()
        now = datetime.now(timezone.utc)
        log_lines = []

        def fake_info(message: str, *args, **kwargs):
            rendered = message % args if args else message
            log_lines.append(rendered)

        import executor.trade_executor as trade_executor_module
        original_logger_info = trade_executor_module.logger.info
        trade_executor_module.logger.info = fake_info

        executor = TradeExecutor(
            task=_build_task(task_id="t-latency-safe-log", t0_time=now + timedelta(seconds=2.2)),
            exchange=exchange,
        )
        try:
            record = await executor.execute()
        finally:
            trade_executor_module.logger.info = original_logger_info

        assert record.status == "SUCCESS"
        sync_log = next(line for line in log_lines if "T0_CLOCK_SYNC:" in line)
        assert "median_offset_ms=" in sync_log
        assert "safe_offset_ms=" in sync_log
        assert "early_entry_safety_margin_ms=" in sync_log

    asyncio.run(scenario())


def test_trade_executor_does_not_block_close_submit_on_slow_log_callback():
    async def scenario():
        exchange = _ImmediateFillExchange()
        task = TradeTask(
            id="t-latency-3",
            exchange="bybit",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc) - timedelta(seconds=1),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )

        async def slow_log_callback(message: str, level: str):
            await asyncio.sleep(0.2)

        executor = TradeExecutor(
            task=task,
            exchange=exchange,
            log_callback=slow_log_callback,
        )
        record = await executor.execute()

        assert record.status == "SUCCESS"
        assert exchange.sell_returned_at is not None
        assert exchange.buy_called_at is not None
        assert exchange.buy_called_at - exchange.sell_returned_at < 0.1

    asyncio.run(scenario())
