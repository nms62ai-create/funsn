import asyncio
from datetime import datetime, timezone

import pytest

from executor.task_manager import TaskManager
from storage.models import EntryStrategy, TradeRecord, TradeTask


class _FakeExchange:
    def __init__(self, name: str):
        self.name = name
        self.has_credentials = True
        self.is_connected = True

    async def get_exchange_info(self, symbol: str) -> dict:
        return {"tick_size": 0.01}

    async def get_mark_price(self, symbol: str) -> float:
        return 100.0


def test_task_manager_rejects_liquidity_catch_for_non_binance():
    async def scenario():
        manager = TaskManager(
            exchanges={
                "binance": _FakeExchange("binance"),
                "bybit": _FakeExchange("bybit"),
            },
            db=object(),
        )

        with pytest.raises(ValueError, match="Binance-only"):
            await manager.create_task(
                exchange="bybit",
                symbol="BTCUSDT",
                t0_time=datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc),
                quantity=1.0,
                funding_rate=0.02,
                strategy="L",
                leverage=5,
            )

    asyncio.run(scenario())


def test_task_manager_skips_duplicate_income_reconciliation_when_executor_already_filled_record(monkeypatch):
    async def scenario():
        class _FakeDb:
            async def save_trade(self, record):
                return 123

        class _IncomeExchange(_FakeExchange):
            def __init__(self, name: str):
                super().__init__(name)
                self.income_calls = 0

            async def get_income_history(self, symbol: str, start_time_ms: int, limit: int = 100):
                self.income_calls += 1
                return [{"incomeType": "REALIZED_PNL", "income": "5.0"}]

        class _FakeLcExecutor:
            def __init__(self, **kwargs):
                self.task = kwargs["task"]

            def cancel(self):
                return None

            async def execute(self):
                return TradeRecord(
                    exchange=self.task.exchange,
                    symbol=self.task.symbol,
                    side="BUY",
                    quantity=self.task.quantity,
                    funding_rate=self.task.funding_rate,
                    strategy=self.task.strategy.value,
                    leverage=self.task.leverage,
                    status="SUCCESS",
                    pnl=10.0,
                    fee=-1.0,
                    funding_paid=0.5,
                    t0_time=self.task.t0_time.isoformat(),
                )

        import executor.lc_executor as lc_executor_module

        monkeypatch.setattr(lc_executor_module, "LiquidityCatchExecutor", _FakeLcExecutor)

        exchange = _IncomeExchange("binance")
        manager = TaskManager(exchanges={"binance": exchange}, db=_FakeDb())
        task = TradeTask(
            id="task-lc-1",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc),
            quantity=1.0,
            funding_rate=0.02,
            strategy=EntryStrategy.LIQUIDITY_CATCH,
            leverage=5,
        )
        manager._active_tasks[task.id] = {
            "task": task,
            "executor": None,
            "asyncio_task": None,
        }

        await manager.start_task(task.id)
        await manager._active_tasks[task.id]["asyncio_task"]

        assert exchange.income_calls == 0

    asyncio.run(scenario())


def test_task_manager_skips_income_reconciliation_for_no_trade_lc_record(monkeypatch):
    async def scenario():
        class _FakeDb:
            async def save_trade(self, record):
                return 123

        class _IncomeExchange(_FakeExchange):
            def __init__(self, name: str):
                super().__init__(name)
                self.income_calls = 0

            async def get_income_history(self, symbol: str, start_time_ms: int, limit: int = 100):
                self.income_calls += 1
                return [{"incomeType": "REALIZED_PNL", "income": "5.0"}]

        class _FakeLcExecutor:
            def __init__(self, **kwargs):
                self.task = kwargs["task"]

            def cancel(self):
                return None

            async def execute(self):
                return TradeRecord(
                    exchange=self.task.exchange,
                    symbol=self.task.symbol,
                    side="BUY",
                    quantity=self.task.quantity,
                    funding_rate=self.task.funding_rate,
                    strategy=self.task.strategy.value,
                    leverage=self.task.leverage,
                    status="NO_TRADE",
                    t0_time=self.task.t0_time.isoformat(),
                )

        import executor.lc_executor as lc_executor_module

        monkeypatch.setattr(lc_executor_module, "LiquidityCatchExecutor", _FakeLcExecutor)

        exchange = _IncomeExchange("binance")
        manager = TaskManager(exchanges={"binance": exchange}, db=_FakeDb())
        task = TradeTask(
            id="task-lc-2",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc),
            quantity=1.0,
            funding_rate=0.02,
            strategy=EntryStrategy.LIQUIDITY_CATCH,
            leverage=5,
        )
        manager._active_tasks[task.id] = {
            "task": task,
            "executor": None,
            "asyncio_task": None,
        }

        await manager.start_task(task.id)
        await manager._active_tasks[task.id]["asyncio_task"]

        assert exchange.income_calls == 0

    asyncio.run(scenario())


def test_task_manager_does_not_flatten_completed_task_on_stop(monkeypatch):
    async def scenario():
        class _ExecutorStub:
            def __init__(self):
                self.cancel_calls = 0

            def cancel(self):
                self.cancel_calls += 1

        class _FlattenExchange(_FakeExchange):
            def __init__(self, name: str):
                super().__init__(name)
                self.flatten_calls = 0

            async def emergency_flatten(self, symbol_quantities=None):
                self.flatten_calls += 1
                return {"cancelled_symbols": 0, "closed_positions": 0, "errors": []}

        exchange = _FlattenExchange("binance")
        manager = TaskManager(exchanges={"binance": exchange}, db=object())
        task = TradeTask(
            id="task-lc-3",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc),
            quantity=1.0,
            funding_rate=0.02,
            strategy=EntryStrategy.LIQUIDITY_CATCH,
            leverage=5,
        )
        finished_task = asyncio.create_task(asyncio.sleep(0))
        await finished_task
        executor = _ExecutorStub()

        manager._active_tasks[task.id] = {
            "task": task,
            "executor": executor,
            "asyncio_task": finished_task,
        }

        await manager.stop_task(task.id, flatten=True)

        assert exchange.flatten_calls == 0
        assert executor.cancel_calls == 0

    asyncio.run(scenario())
