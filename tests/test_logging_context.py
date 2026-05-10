import asyncio
import logging
from datetime import datetime, timedelta, timezone

import main
from executor.trade_executor import TradeExecutor
from storage.models import EntryStrategy, OrderBookSnapshot, OrderResult, TradeTask


def test_trade_executor_log_callback_includes_instrument_label():
    async def scenario():
        messages = []

        async def log_cb(message: str, level: str):
            messages.append((message, level))

        task = TradeTask(
            id="ctx-task-1",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        executor = TradeExecutor(task=task, exchange=object(), log_callback=log_cb)

        await executor._log("context test")

        assert len(messages) == 1
        assert "[ctx-task]" in messages[0][0]
        assert "[binance:BTCUSDT]" in messages[0][0]

    asyncio.run(scenario())


def test_main_trade_status_logging_includes_instrument_label(monkeypatch):
    async def scenario():
        logs = []

        def fake_info(message: str, *args, **kwargs):
            logs.append(message % args if args else message)

        async def fake_broadcast(msg_type: str, data: dict):
            return None

        monkeypatch.setattr(main.logger, "info", fake_info)
        monkeypatch.setattr(main, "ws_broadcast", fake_broadcast)
        monkeypatch.setattr(main, "notifier", None)

        await main.on_trade_status("task-123", {
            "state": "DONE",
            "exchange": "binance",
            "symbol": "BTCUSDT",
        })

        assert logs
        assert "binance:BTCUSDT" in logs[0]
        assert "task-123" in logs[0]

    asyncio.run(scenario())


def test_exchange_aware_formatter_infers_exchange_time_from_logger_name(monkeypatch):
    class _OffsetExchange:
        def get_time_offset_ms(self):
            return 900

    monkeypatch.setattr(main, "exchanges", {"binance": _OffsetExchange()})
    monkeypatch.setattr("main.time.time", lambda: 1700000000.0)
    record = logging.LogRecord(
        name="core.exchanges.binance",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="Binance adapter connected",
        args=(),
        exc_info=None,
    )

    rendered = main.log_formatter.format(record)

    assert rendered.startswith("22:13:20 [INFO] core.exchanges.binance: Binance adapter connected")


class _DiagnosticExchange:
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
        return None

    async def place_limit_order(self, symbol: str, side: str, price: float, quantity: float):
        return OrderResult(order_id="sell-1", status="FILLED", filled_price=price, filled_qty=quantity)

    async def cancel_all_orders(self, symbol: str):
        return True

    async def market_close(self, symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
        return OrderResult(order_id="buy-1", status="FILLED", filled_price=1.0, filled_qty=quantity)

    async def disconnect_orderbook(self, symbol: str):
        return None

    async def disconnect_user_data(self):
        return None


class _TradeAwareDiagnosticExchange(_DiagnosticExchange):
    async def connect_orderbook(self, symbol: str, callback):
        await callback(OrderBookSnapshot(
            best_bid=1.00,
            best_bid_qty=100.0,
            best_ask=1.07,
            best_ask_qty=100.0,
            timestamp=int((datetime.now(timezone.utc) - timedelta(milliseconds=950)).timestamp() * 1000),
        ))

    async def connect_market_trades(self, symbol: str, callback):
        await callback({
            "symbol": symbol,
            "price": 0.98,
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
            "side": "Sell",
        })

    async def disconnect_market_trades(self, symbol: str):
        return None


class _ClockAwareExchange(_DiagnosticExchange):
    def __init__(self, offset_ms: int):
        self._offset_ms = offset_ms

    async def sync_time(self):
        return None

    def get_time_offset_ms(self):
        return self._offset_ms

    def get_clock_diagnostics(self):
        return {
            "exchange": "bybit",
            "offset_ms": self._offset_ms,
            "sync_rtt_ms": 42,
            "server_time_ms": 1700000000900,
        }


def test_trade_executor_emits_submit_diagnostic_markers(monkeypatch):
    async def scenario():
        messages = []
        log_lines = []

        async def log_cb(message: str, level: str):
            messages.append((message, level))

        def fake_info(message: str, *args, **kwargs):
            log_lines.append(message % args if args else message)

        task = TradeTask(
            id="ctx-task-2",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc) - timedelta(seconds=1),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        monkeypatch.setattr("executor.trade_executor.logger.info", fake_info)
        executor = TradeExecutor(task=task, exchange=_DiagnosticExchange(), log_callback=log_cb)

        record = await executor.execute()

        assert record.status == "SUCCESS"
        assert messages
        assert any("T0_MARK" in m for m in log_lines)
        assert any("ENTRY_OFFSET_CALC" in m for m in log_lines)
        assert any("ENTRY_SUBMIT_START" in m for m in log_lines)
        assert any("ENTRY_SUBMIT_DONE" in m for m in log_lines)
        assert any("CLOSE_SUBMIT_START" in m for m in log_lines)
        assert any("CLOSE_SUBMIT_DONE" in m for m in log_lines)

    asyncio.run(scenario())


def test_trade_executor_logs_trade_reference_for_aggressive_strategy(monkeypatch):
    async def scenario():
        log_lines = []

        def fake_info(message: str, *args, **kwargs):
            log_lines.append(message % args if args else message)

        task = TradeTask(
            id="ctx-task-2b",
            exchange="bybit",
            symbol="ORDERUSDT",
            t0_time=datetime.now(timezone.utc) - timedelta(seconds=1),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        monkeypatch.setattr("executor.trade_executor.logger.info", fake_info)
        executor = TradeExecutor(task=task, exchange=_TradeAwareDiagnosticExchange())

        record = await executor.execute()

        assert record.status == "SUCCESS"
        entry_logs = [m for m in log_lines if "ENTRY_OFFSET_CALC" in m]
        assert entry_logs
        assert "trade_ref_price=0.98" in entry_logs[0]
        assert "last_trade_price=0.98" in entry_logs[0]
        assert "last_trade_age_ms=" in entry_logs[0]

    asyncio.run(scenario())


def test_trade_executor_log_uses_exchange_clock_offset(monkeypatch):
    async def scenario():
        captured = []

        def fake_info(message: str, *args, **kwargs):
            rendered = message % args if args else message
            captured.append((rendered, kwargs.get("extra")))

        monkeypatch.setattr("executor.trade_executor.logger.info", fake_info)
        monkeypatch.setattr("executor.trade_executor.time.time", lambda: 1700000000.0)

        task = TradeTask(
            id="ctx-task-2c",
            exchange="bybit",
            symbol="ORDERUSDT",
            t0_time=datetime.now(timezone.utc),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        executor = TradeExecutor(task=task, exchange=_ClockAwareExchange(offset_ms=900))
        await executor._sync_exchange_clock()
        await executor._log("clock test")

        assert captured
        assert captured[0][0].startswith("[22:13:20.900]")
        assert captured[0][1]["exchange_time_ms"] == 1700000000900

    asyncio.run(scenario())


def test_trade_executor_logs_clock_sync_markers(monkeypatch):
    async def scenario():
        log_lines = []

        def fake_info(message: str, *args, **kwargs):
            log_lines.append(message % args if args else message)

        task = TradeTask(
            id="ctx-task-2d",
            exchange="bybit",
            symbol="ORDERUSDT",
            t0_time=datetime.now(timezone.utc) - timedelta(seconds=1),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        monkeypatch.setattr("executor.trade_executor.logger.info", fake_info)
        executor = TradeExecutor(task=task, exchange=_ClockAwareExchange(offset_ms=900))

        await executor.execute()

        assert any("CLOCK_SYNC:" in m for m in log_lines)
        assert any("T0_CLOCK_SYNC:" in m for m in log_lines)
        assert any("offset_ms=900" in m for m in log_lines if "CLOCK_SYNC:" in m or "T0_CLOCK_SYNC:" in m)
        assert any("sync_rtt_ms=42" in m for m in log_lines if "CLOCK_SYNC:" in m or "T0_CLOCK_SYNC:" in m)

    asyncio.run(scenario())


def test_trade_executor_logs_user_data_exchange_timestamps(monkeypatch):
    async def scenario():
        log_lines = []

        def fake_info(message: str, *args, **kwargs):
            log_lines.append(message % args if args else message)

        task = TradeTask(
            id="ctx-task-3",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        monkeypatch.setattr("executor.trade_executor.logger.info", fake_info)
        executor = TradeExecutor(task=task, exchange=object())
        executor._sell_order_id = "12345"

        await executor._on_user_data({
            "e": "ORDER_TRADE_UPDATE",
            "E": 1700000000111,
            "o": {
                "s": "BTCUSDT",
                "i": "12345",
                "X": "FILLED",
                "ap": "1.23",
                "z": "1.0",
                "T": 1700000000222,
                "c": "FSNPRTEST123",
            },
        })

        assert any("ORDER_EVENT" in m for m in log_lines)
        assert any("event_ms=1700000000111" in m for m in log_lines if "ORDER_EVENT" in m)
        assert any("trade_ms=1700000000222" in m for m in log_lines if "ORDER_EVENT" in m)

    asyncio.run(scenario())


def test_trade_executor_logs_fill_latency_markers(monkeypatch):
    async def scenario():
        log_lines = []

        def fake_info(message: str, *args, **kwargs):
            log_lines.append(message % args if args else message)

        task = TradeTask(
            id="ctx-task-4",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        monkeypatch.setattr("executor.trade_executor.logger.info", fake_info)
        executor = TradeExecutor(task=task, exchange=object())
        executor._t0_perf = 10.0
        executor._entry_submit_perf = 10.1
        executor._close_submit_perf = 10.2
        executor._configured_t0_ms = 1700000000200
        executor._sell_order_id = "sell-1"
        executor._buy_order_id = "buy-1"
        perf_values = iter([10.35, 10.36, 10.55, 10.56])
        monkeypatch.setattr("executor.trade_executor.time.perf_counter", lambda: next(perf_values))

        await executor._on_user_data({
            "e": "ORDER_TRADE_UPDATE",
            "E": 1700000000111,
            "o": {
                "s": "BTCUSDT",
                "i": "sell-1",
                "X": "FILLED",
                "ap": "1.23",
                "z": "1.0",
                "T": 1700000000222,
                "c": "FSNPRTEST123",
            },
        })
        await executor._on_user_data({
            "e": "ORDER_TRADE_UPDATE",
            "E": 1700000000333,
            "o": {
                "s": "BTCUSDT",
                "i": "buy-1",
                "X": "FILLED",
                "ap": "1.11",
                "z": "1.0",
                "T": 1700000000444,
                "c": "FSNPRTEST124",
            },
        })

        assert any("SELL_FILL_LATENCY" in m for m in log_lines)
        assert any("BUY_FILL_LATENCY" in m for m in log_lines)
        assert any("configured_t0_ms=1700000000200" in m for m in log_lines if "SELL_FILL_LATENCY" in m)
        assert any("exchange_fill_delta_ms=22" in m for m in log_lines if "SELL_FILL_LATENCY" in m)
        assert any("exchange_fill_delta_ms=244" in m for m in log_lines if "BUY_FILL_LATENCY" in m)

    asyncio.run(scenario())


def test_trade_executor_replays_early_fill_event_after_order_binding(monkeypatch):
    async def scenario():
        log_lines = []

        def fake_info(message: str, *args, **kwargs):
            log_lines.append(message % args if args else message)

        task = TradeTask(
            id="ctx-task-5",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        monkeypatch.setattr("executor.trade_executor.logger.info", fake_info)
        executor = TradeExecutor(task=task, exchange=object())
        executor._t0_perf = 10.0
        executor._entry_submit_perf = 10.1
        perf_values = iter([10.35, 10.36])
        monkeypatch.setattr("executor.trade_executor.time.perf_counter", lambda: next(perf_values))

        await executor._on_user_data({
            "e": "ORDER_TRADE_UPDATE",
            "E": 1700000000111,
            "o": {
                "s": "BTCUSDT",
                "i": "sell-early",
                "X": "FILLED",
                "ap": "1.23",
                "z": "1.0",
                "T": 1700000000222,
                "c": "FSNPR-EARLY",
            },
        })

        assert not executor._sell_filled.is_set()

        executor._bind_submitted_order(
            "SELL",
            OrderResult(
                order_id="sell-early",
                status="NEW",
                client_order_id="FSNPR-EARLY",
            ),
            1.23,
        )

        assert executor._sell_filled.is_set()
        assert executor._sell_result is not None
        assert executor._sell_result.order_id == "sell-early"
        assert any("SELL_FILL_LATENCY" in m for m in log_lines)

    asyncio.run(scenario())
