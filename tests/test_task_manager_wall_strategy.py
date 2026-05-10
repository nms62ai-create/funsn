import asyncio
import sys
import types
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


class _FakeDb:
    async def save_trade(self, record):
        return 123


def test_entry_strategy_w_defaults_are_serialized():
    task = TradeTask(
        id="task-w-1",
        exchange="bybit",
        symbol="BTCUSDT",
        t0_time=datetime(2026, 4, 29, 8, 0, tzinfo=timezone.utc),
        quantity=1.0,
        funding_rate=0.01,
        strategy=EntryStrategy("W"),
        leverage=5,
    )

    payload = task.to_dict()

    assert payload["strategy"] == "W"
    assert payload["wall_baseline_seconds"] == 20.0
    assert payload["wall_entry_window_ms"] == 250
    assert payload["wall_min_bid_multiplier"] == 2.5
    assert payload["wall_sdk_mode"] == "log_only"


def test_task_manager_rejects_wall_strategy_for_non_bybit():
    async def scenario():
        manager = TaskManager(
            exchanges={
                "binance": _FakeExchange("binance"),
                "bybit": _FakeExchange("bybit"),
            },
            db=_FakeDb(),
        )

        with pytest.raises(ValueError, match="Bybit-only"):
            await manager.create_task(
                exchange="binance",
                symbol="BTCUSDT",
                t0_time=datetime(2026, 4, 29, 8, 0, tzinfo=timezone.utc),
                quantity=1.0,
                funding_rate=0.01,
                strategy="W",
                leverage=5,
            )

    asyncio.run(scenario())


def test_task_manager_routes_wall_strategy_to_wall_executor(monkeypatch):
    async def scenario():
        created = []

        class _FakeWallExecutor:
            def __init__(self, **kwargs):
                created.append(kwargs)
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

        fake_module = types.ModuleType("executor.bybit_wall_executor")
        fake_module.BybitWallExecutor = _FakeWallExecutor
        monkeypatch.setitem(sys.modules, "executor.bybit_wall_executor", fake_module)

        class _UnexpectedTradeExecutor:
            def __init__(self, **kwargs):
                raise AssertionError("W strategy must not use TradeExecutor")

        monkeypatch.setattr("executor.task_manager.TradeExecutor", _UnexpectedTradeExecutor)

        manager = TaskManager(exchanges={"bybit": _FakeExchange("bybit")}, db=_FakeDb())
        result = await manager.create_task(
            exchange="bybit",
            symbol="BTCUSDT",
            t0_time=datetime(2026, 4, 29, 8, 0, tzinfo=timezone.utc),
            quantity=1.0,
            funding_rate=0.01,
            strategy="W",
            leverage=5,
            wall_sdk_mode="guard",
        )

        await manager.start_task(result["id"])
        await manager._active_tasks[result["id"]]["asyncio_task"]

        assert len(created) == 1
        assert created[0]["task"].strategy == EntryStrategy("W")
        assert created[0]["task"].wall_sdk_mode == "guard"
        assert created[0]["exchange"].name == "bybit"

    asyncio.run(scenario())
