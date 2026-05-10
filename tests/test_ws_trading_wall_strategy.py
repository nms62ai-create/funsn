import asyncio

from ws.handlers.trading import handle_create_task, handle_stop_task


class _FakeTaskManager:
    def __init__(self):
        self.calls = []
        self.started = []
        self.stopped = []

    async def create_task(self, **kwargs):
        self.calls.append(kwargs)
        return {"id": "task-w", "strategy": kwargs["strategy"], **kwargs}

    async def start_task(self, task_id):
        self.started.append(task_id)
        return True

    async def stop_task(self, task_id, flatten=False):
        self.stopped.append((task_id, flatten))
        return True


class _FakeCtx:
    def __init__(self):
        self.task_manager = _FakeTaskManager()


def test_create_task_passes_wall_strategy_fields():
    async def scenario():
        ctx = _FakeCtx()
        replies = []

        async def reply(event, payload):
            replies.append((event, payload))

        await handle_create_task(ctx, None, {
            "exchange": "bybit",
            "symbol": "BTCUSDT",
            "t0_time": "08:00:00.250",
            "quantity": 1.0,
            "funding_rate": 0.01,
            "strategy": "W",
            "leverage": 5,
            "wall_baseline_seconds": 20,
            "wall_entry_window_ms": 250,
            "wall_danger_window_seconds": 2,
            "wall_position_timeout_seconds": 15,
            "wall_baseline_band_pct": 1,
            "wall_min_bid_multiplier": 2.5,
            "wall_ioc_offset_pct": 0.03,
            "wall_sdk_mode": "guard",
        }, reply)

        call = ctx.task_manager.calls[0]
        assert replies[0][0] == "task_created"
        assert call["strategy"] == "W"
        assert call["wall_baseline_seconds"] == 20.0
        assert call["wall_entry_window_ms"] == 250
        assert call["wall_danger_window_seconds"] == 2.0
        assert call["wall_position_timeout_seconds"] == 15.0
        assert call["wall_min_bid_multiplier"] == 2.5
        assert call["wall_ioc_offset_pct"] == 0.03
        assert call["wall_sdk_mode"] == "guard"

    asyncio.run(scenario())


def test_create_task_applies_wall_defaults_when_omitted():
    async def scenario():
        ctx = _FakeCtx()

        async def reply(event, payload):
            return None

        await handle_create_task(ctx, None, {
            "exchange": "bybit",
            "symbol": "BTCUSDT",
            "t0_time": "08:00:00",
            "quantity": 1.0,
            "funding_rate": 0.01,
            "strategy": "W",
            "leverage": 5,
        }, reply)

        call = ctx.task_manager.calls[0]
        assert call["wall_baseline_seconds"] == 20.0
        assert call["wall_entry_window_ms"] == 250
        assert call["wall_danger_window_seconds"] == 2.0
        assert call["wall_position_timeout_seconds"] == 15.0
        assert call["wall_min_bid_multiplier"] == 2.5
        assert call["wall_sdk_mode"] == "log_only"

    asyncio.run(scenario())


def test_create_task_rejects_invalid_wall_sdk_mode():
    async def scenario():
        ctx = _FakeCtx()
        replies = []

        async def reply(event, payload):
            replies.append((event, payload))

        await handle_create_task(ctx, None, {
            "exchange": "bybit",
            "symbol": "BTCUSDT",
            "t0_time": "08:00:00",
            "quantity": 1.0,
            "funding_rate": 0.01,
            "strategy": "W",
            "leverage": 5,
            "wall_sdk_mode": "panic",
        }, reply)

        assert ctx.task_manager.calls == []
        assert replies[0][0] == "error"
        assert "wall_sdk_mode" in replies[0][1]["message"]

    asyncio.run(scenario())


def test_create_task_auto_start_starts_before_reply():
    async def scenario():
        ctx = _FakeCtx()
        replies = []

        async def reply(event, payload):
            replies.append((event, payload))

        await handle_create_task(ctx, None, {
            "exchange": "bybit",
            "symbol": "BTCUSDT",
            "t0_time": "08:00:00",
            "quantity": 1.0,
            "funding_rate": 0.01,
            "strategy": "W",
            "leverage": 5,
            "auto_start": True,
        }, reply)

        assert ctx.task_manager.started == ["task-w"]
        assert replies[0][0] == "task_created"
        assert replies[0][1]["id"] == "task-w"
        assert replies[0][1]["state"] == "MONITORING"

    asyncio.run(scenario())


def test_stop_task_is_idempotent_when_task_already_gone():
    class MissingTaskManager(_FakeTaskManager):
        async def stop_task(self, task_id, flatten=False):
            raise ValueError(f"Task not found: {task_id}")

    async def scenario():
        ctx = _FakeCtx()
        ctx.task_manager = MissingTaskManager()
        replies = []

        async def reply(event, payload):
            replies.append((event, payload))

        await handle_stop_task(ctx, None, {"task_id": "missing-task"}, reply)

        assert replies == [("task_stopped", {"task_id": "missing-task"})]

    asyncio.run(scenario())
