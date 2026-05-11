"""WS-layer tests for the S (SDK Adaptive) strategy create-task path."""

from __future__ import annotations

import asyncio

from ws.handlers.trading import handle_create_task


class _FakeTaskManager:
    def __init__(self):
        self.calls = []
        self.started = []

    async def create_task(self, **kwargs):
        self.calls.append(kwargs)
        return {"id": "task-s", "strategy": kwargs["strategy"], **kwargs}

    async def start_task(self, task_id):
        self.started.append(task_id)
        return True


class _FakeCtx:
    def __init__(self):
        self.task_manager = _FakeTaskManager()


def _base_payload(**overrides) -> dict:
    payload = {
        "exchange": "binance",
        "symbol": "BTCUSDT",
        "t0_time": "08:00:00",
        "quantity": 1.0,
        "funding_rate": 0.01,
        "strategy": "S",
        "leverage": 5,
    }
    payload.update(overrides)
    return payload


def test_create_task_passes_sdk_strategy_fields():
    async def scenario():
        ctx = _FakeCtx()
        replies = []

        async def reply(event, payload):
            replies.append((event, payload))

        await handle_create_task(ctx, None, _base_payload(
            sdk_mode="log_only",
            sdk_prewarm_seconds=120,
            sdk_entry_window_ms=4000,
            sdk_max_holding_ms=5000,
            sdk_min_confidence=0.45,
            sdk_flow_window_ms=200,
            sdk_extrema_window_ms=500,
            sdk_vpin_mid=0.35,
            sdk_vpin_high=0.6,
            sdk_z_floor=1.2,
            sdk_velocity_threshold_aggr=0.6,
            sdk_velocity_threshold_norm=1.1,
            sdk_velocity_threshold_cons=1.8,
            sdk_rv_scaling_enabled=True,
            sdk_extrema_guard_k=3.0,
        ), reply)

        assert replies[0][0] == "task_created"
        call = ctx.task_manager.calls[0]
        assert call["strategy"] == "S"
        assert call["sdk_mode"] == "log_only"
        assert call["sdk_prewarm_seconds"] == 120.0
        assert call["sdk_entry_window_ms"] == 4000
        assert call["sdk_max_holding_ms"] == 5000
        assert call["sdk_min_confidence"] == 0.45
        assert call["sdk_flow_window_ms"] == 200
        assert call["sdk_extrema_window_ms"] == 500
        assert call["sdk_vpin_mid"] == 0.35
        assert call["sdk_vpin_high"] == 0.6
        assert call["sdk_z_floor"] == 1.2
        assert call["sdk_velocity_threshold_aggr"] == 0.6
        assert call["sdk_velocity_threshold_norm"] == 1.1
        assert call["sdk_velocity_threshold_cons"] == 1.8
        assert call["sdk_rv_scaling_enabled"] is True
        assert call["sdk_extrema_guard_k"] == 3.0

    asyncio.run(scenario())


def test_create_task_applies_sdk_defaults_when_omitted():
    async def scenario():
        ctx = _FakeCtx()

        async def reply(event, payload):
            return None

        await handle_create_task(ctx, None, _base_payload(), reply)

        call = ctx.task_manager.calls[0]
        assert call["sdk_mode"] == "primary"
        assert call["sdk_prewarm_seconds"] == 180.0
        assert call["sdk_entry_window_ms"] == 5000
        assert call["sdk_max_holding_ms"] == 5000
        assert call["sdk_min_confidence"] == 0.3
        assert call["sdk_flow_window_ms"] == 150
        assert call["sdk_extrema_window_ms"] == 400
        assert call["sdk_vpin_mid"] == 0.3
        assert call["sdk_vpin_high"] == 0.5
        assert call["sdk_z_floor"] == 1.0
        assert call["sdk_velocity_threshold_aggr"] == 0.5
        assert call["sdk_velocity_threshold_norm"] == 1.0
        assert call["sdk_velocity_threshold_cons"] == 1.5
        assert call["sdk_rv_scaling_enabled"] is True
        assert call["sdk_extrema_guard_k"] == 2.0

    asyncio.run(scenario())


def test_create_task_rejects_invalid_sdk_mode():
    async def scenario():
        ctx = _FakeCtx()
        replies = []

        async def reply(event, payload):
            replies.append((event, payload))

        await handle_create_task(ctx, None, _base_payload(sdk_mode="spicy"), reply)

        assert ctx.task_manager.calls == []
        assert replies[0][0] == "error"
        assert "sdk_mode" in replies[0][1]["message"]

    asyncio.run(scenario())


def test_create_task_rejects_invalid_velocity_order():
    async def scenario():
        ctx = _FakeCtx()
        replies = []

        async def reply(event, payload):
            replies.append((event, payload))

        await handle_create_task(ctx, None, _base_payload(
            sdk_velocity_threshold_aggr=2.0,   # must be smaller than norm/cons
            sdk_velocity_threshold_norm=1.0,
            sdk_velocity_threshold_cons=0.5,
        ), reply)

        assert ctx.task_manager.calls == []
        assert replies[0][0] == "error"
        assert "sdk_velocity_threshold" in replies[0][1]["message"]

    asyncio.run(scenario())


def test_create_task_rejects_vpin_mid_above_high():
    async def scenario():
        ctx = _FakeCtx()
        replies = []

        async def reply(event, payload):
            replies.append((event, payload))

        await handle_create_task(ctx, None, _base_payload(
            sdk_vpin_mid=0.8,
            sdk_vpin_high=0.5,
        ), reply)

        assert ctx.task_manager.calls == []
        assert replies[0][0] == "error"
        assert "sdk_vpin_mid" in replies[0][1]["message"]

    asyncio.run(scenario())


def test_create_task_auto_start_works_for_sdk_strategy():
    async def scenario():
        ctx = _FakeCtx()
        replies = []

        async def reply(event, payload):
            replies.append((event, payload))

        await handle_create_task(ctx, None, _base_payload(auto_start=True), reply)

        assert ctx.task_manager.started == ["task-s"]
        assert replies[0][0] == "task_created"
        assert replies[0][1]["id"] == "task-s"
        assert replies[0][1]["state"] == "MONITORING"

    asyncio.run(scenario())
