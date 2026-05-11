"""Tests for the S (SDK Adaptive) strategy routing inside TaskManager."""

from __future__ import annotations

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


def test_entry_strategy_s_has_defaults_in_task_payload():
    task = TradeTask(
        id="task-s-1",
        exchange="binance",
        symbol="BTCUSDT",
        t0_time=datetime(2026, 4, 29, 8, 0, tzinfo=timezone.utc),
        quantity=1.0,
        funding_rate=0.01,
        strategy=EntryStrategy("S"),
        leverage=5,
    )

    payload = task.to_dict()

    assert payload["strategy"] == "S"
    assert payload["sdk_mode"] == "primary"
    assert payload["sdk_prewarm_seconds"] == 180.0
    assert payload["sdk_entry_window_ms"] == 5000
    assert payload["sdk_max_holding_ms"] == 5000
    assert payload["sdk_min_confidence"] == 0.3
    assert payload["sdk_flow_window_ms"] == 150
    assert payload["sdk_extrema_window_ms"] == 400
    assert payload["sdk_velocity_threshold_aggr"] == 0.5
    assert payload["sdk_velocity_threshold_norm"] == 1.0
    assert payload["sdk_velocity_threshold_cons"] == 1.5
    assert payload["sdk_rv_scaling_enabled"] is True


def test_task_manager_accepts_s_strategy_on_both_exchanges():
    """S strategy is exchange-agnostic -- unlike W (Bybit-only) and L (Binance-only)."""
    async def scenario():
        manager = TaskManager(
            exchanges={
                "binance": _FakeExchange("binance"),
                "bybit": _FakeExchange("bybit"),
            },
            db=_FakeDb(),
        )

        # Both exchanges must accept without raising.
        for ex in ("binance", "bybit"):
            result = await manager.create_task(
                exchange=ex,
                symbol="BTCUSDT",
                t0_time=datetime(2026, 4, 29, 8, 0, tzinfo=timezone.utc),
                quantity=1.0,
                funding_rate=0.01,
                strategy="S",
                leverage=5,
            )
            assert result["strategy"] == "S"
            assert result["exchange"] == ex

    asyncio.run(scenario())


def test_task_manager_routes_s_strategy_to_sdk_executor(monkeypatch):
    async def scenario():
        created = []

        class _FakeSDKExecutor:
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

        fake_module = types.ModuleType("executor.sdk_executor")
        fake_module.SDKExecutor = _FakeSDKExecutor
        monkeypatch.setitem(sys.modules, "executor.sdk_executor", fake_module)

        class _UnexpectedTradeExecutor:
            def __init__(self, **kwargs):
                raise AssertionError("S strategy must not use TradeExecutor")

        monkeypatch.setattr("executor.task_manager.TradeExecutor", _UnexpectedTradeExecutor)

        manager = TaskManager(exchanges={"binance": _FakeExchange("binance")}, db=_FakeDb())
        result = await manager.create_task(
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime(2026, 4, 29, 8, 0, tzinfo=timezone.utc),
            quantity=1.0,
            funding_rate=0.01,
            strategy="S",
            leverage=5,
            sdk_mode="log_only",
            sdk_min_confidence=0.6,
        )

        await manager.start_task(result["id"])
        await manager._active_tasks[result["id"]]["asyncio_task"]

        assert len(created) == 1
        assert created[0]["task"].strategy == EntryStrategy("S")
        assert created[0]["task"].sdk_mode == "log_only"
        assert created[0]["task"].sdk_min_confidence == 0.6

    asyncio.run(scenario())
