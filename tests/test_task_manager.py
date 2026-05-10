import asyncio
from datetime import datetime, timedelta, timezone

from executor.task_manager import TaskManager
from storage.models import EntryStrategy, TaskState, TradeRecord, TradeTask


class FakeExchange:
    def __init__(self, has_credentials=True):
        self._has_credentials = has_credentials
        self.emergency_calls = 0
        self.last_symbol_quantities = None

    @property
    def has_credentials(self):
        return self._has_credentials

    async def get_exchange_info(self, symbol: str):
        return {"tick_size": 0.1}

    async def emergency_flatten(self, symbol_quantities=None):
        self.emergency_calls += 1
        self.last_symbol_quantities = symbol_quantities
        return {
            "cancelled_symbols": len(symbol_quantities or {}),
            "closed_positions": len(symbol_quantities or {}),
            "errors": [],
        }


class FakeExchangeWithMarket(FakeExchange):
    async def get_mark_price(self, symbol: str):
        return 33.0

    async def get_exchange_info(self, symbol: str):
        return {
            "tick_size": 0.01,
            "step_size": 0.1,
            "quantity_precision": 1,
        }


class FakeExchangeWithIncome(FakeExchange):
    async def get_income_history(self, symbol: str, start_time_ms: int, limit: int = 100):
        return [
            {"incomeType": "REALIZED_PNL", "income": 4.2},
            {"incomeType": "COMMISSION", "income": -0.3},
            {"incomeType": "FUNDING_FEE", "income": 0.8},
        ]


class FakeDatabase:
    def __init__(self):
        self.saved = []

    async def save_trade(self, trade: TradeRecord) -> int:
        self.saved.append(trade)
        return len(self.saved)


class FakeExecutorSuccess:
    def __init__(self, task, exchange, log_callback=None, status_callback=None):
        self.task = task
        self.exchange = exchange
        self.log_callback = log_callback
        self.status_callback = status_callback
        self.cancelled = False

    def cancel(self):
        self.cancelled = True

    async def execute(self):
        return TradeRecord(
            exchange=self.task.exchange,
            symbol=self.task.symbol,
            side="SELL",
            entry_price=100.0,
            close_price=99.5,
            quantity=self.task.quantity,
            funding_rate=self.task.funding_rate,
            strategy=self.task.strategy.value,
            leverage=self.task.leverage,
            status="SUCCESS",
            pnl=0.5,
            t0_time=self.task.t0_time.isoformat(),
            executed_at=datetime.now(timezone.utc).isoformat(),
            duration_ms=25,
        )


class FakeExecutorFailure(FakeExecutorSuccess):
    async def execute(self):
        raise RuntimeError("executor failed")


class FakeExecutorFailedRecord(FakeExecutorSuccess):
    async def execute(self):
        return TradeRecord(
            exchange=self.task.exchange,
            symbol=self.task.symbol,
            side="SELL",
            entry_price=None,
            close_price=None,
            quantity=self.task.quantity,
            funding_rate=self.task.funding_rate,
            strategy=self.task.strategy.value,
            leverage=self.task.leverage,
            status="FAILED",
            pnl=None,
            t0_time=self.task.t0_time.isoformat(),
            executed_at=datetime.now(timezone.utc).isoformat(),
            duration_ms=25,
        )


def _future_t0():
    return datetime.now(timezone.utc) + timedelta(seconds=60)


async def _wait_until_no_active_tasks(manager: TaskManager, timeout=1.0):
    started = asyncio.get_running_loop().time()
    while manager.get_active_tasks():
        if asyncio.get_running_loop().time() - started > timeout:
            raise TimeoutError("Task did not finish in time")
        await asyncio.sleep(0.01)


def test_create_task_validates_input():
    async def scenario():
        manager = TaskManager({"binance": FakeExchange(has_credentials=True)}, FakeDatabase())
        t0 = _future_t0()

        try:
            await manager.create_task("binance", "", t0, 1.0, 0.01, "A", 5)
            raise AssertionError("Expected ValueError for empty symbol")
        except ValueError as exc:
            assert "Symbol is required" in str(exc)

        try:
            await manager.create_task("binance", "ETHUSDT", t0, 0.0, 0.01, "A", 5)
            raise AssertionError("Expected ValueError for invalid quantity")
        except ValueError as exc:
            assert "Quantity must be greater than 0" in str(exc)

        try:
            await manager.create_task("binance", "ETHUSDT", t0, 1.0, 0.0, "A", 5)
            raise AssertionError("Expected ValueError for invalid funding")
        except ValueError as exc:
            assert "Funding rate must be greater than 0" in str(exc)

    asyncio.run(scenario())


def test_create_task_accepts_manual_ff_percent():
    async def scenario():
        manager = TaskManager({"binance": FakeExchange(has_credentials=True)}, FakeDatabase())
        task = await manager.create_task(
            exchange="binance",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy="A",
            leverage=5,
            ff_pct=0.008,
        )

        assert task["ff_pct"] == 0.008

    asyncio.run(scenario())


def test_create_task_accepts_l1_for_binance():
    async def scenario():
        manager = TaskManager({"binance": FakeExchange(has_credentials=True)}, FakeDatabase())
        task = await manager.create_task(
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy="L1",
            leverage=5,
        )

        assert task["strategy"] == "L1"

    asyncio.run(scenario())


def test_create_task_rejects_l1_for_non_binance():
    async def scenario():
        manager = TaskManager({"bybit": FakeExchange(has_credentials=True)}, FakeDatabase())

        try:
            await manager.create_task(
                exchange="bybit",
                symbol="BTCUSDT",
                t0_time=_future_t0(),
                quantity=1.0,
                funding_rate=0.01,
                strategy="L1",
                leverage=5,
            )
            raise AssertionError("Expected ValueError for non-Binance L1")
        except ValueError as exc:
            assert "Liquidity Catch is Binance-only" in str(exc)

    asyncio.run(scenario())


def test_create_task_converts_usdt_quantity_to_coin_quantity():
    async def scenario():
        manager = TaskManager({"bybit": FakeExchangeWithMarket(has_credentials=True)}, FakeDatabase())
        task = await manager.create_task(
            exchange="bybit",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=100.0,
            quantity_mode="usdt",
            funding_rate=0.01,
            strategy="A",
            leverage=5,
        )

        assert task["quantity"] == 3.0
        assert task["notional_usdt"] == 100.0

    asyncio.run(scenario())


def test_stop_task_removes_idle_task():
    async def scenario():
        manager = TaskManager({"binance": FakeExchange(has_credentials=True)}, FakeDatabase())
        task = await manager.create_task(
            exchange="binance",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy="A",
            leverage=5,
        )

        assert len(manager.get_active_tasks()) == 1
        await manager.stop_task(task["id"])
        assert manager.get_active_tasks() == []

    asyncio.run(scenario())


def test_add_task_rejects_exchange_without_credentials():
    async def scenario():
        manager = TaskManager({"bybit": FakeExchange(has_credentials=False)}, FakeDatabase())
        task = TradeTask(
            id="tg-task-1",
            exchange="bybit",
            symbol="BLURUSDT",
            t0_time=_future_t0(),
            quantity=10.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=10,
            tick_size=0.000001,
        )

        try:
            await manager.add_task(task)
            raise AssertionError("Expected ValueError for missing API keys")
        except ValueError as exc:
            assert "No API keys configured for bybit" in str(exc)

        assert manager.get_active_tasks() == []

    asyncio.run(scenario())


def test_stop_task_with_flatten_triggers_exchange_emergency_flatten():
    async def scenario():
        exchange = FakeExchange(has_credentials=True)
        manager = TaskManager({"binance": exchange}, FakeDatabase())
        task = await manager.create_task(
            exchange="binance",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=2.5,
            funding_rate=0.01,
            strategy="A",
            leverage=5,
        )

        await manager.stop_task(task["id"], flatten=True)

        assert exchange.emergency_calls == 1
        assert exchange.last_symbol_quantities == {"ETHUSDT": 2.5}
        assert manager.get_active_tasks() == []

    asyncio.run(scenario())


def test_start_task_persists_trade_and_sends_done(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.task_manager.TradeExecutor", FakeExecutorSuccess)

        db = FakeDatabase()
        manager = TaskManager({"binance": FakeExchange(has_credentials=True)}, db)
        statuses = []

        async def status_cb(task_id, status):
            statuses.append((task_id, status))

        manager.set_status_callback(status_cb)

        task = await manager.create_task(
            exchange="binance",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy="A",
            leverage=5,
        )

        await manager.start_task(task["id"])
        await _wait_until_no_active_tasks(manager)

        assert len(db.saved) == 1
        done_status = next(s for _, s in statuses if s["state"] == "DONE")
        assert done_status["symbol"] == "ETHUSDT"
        assert done_status["exchange"] == "binance"

    asyncio.run(scenario())


def test_start_task_reports_monitoring_until_executor_enters_warmup(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.task_manager.TradeExecutor", FakeExecutorSuccess)

        manager = TaskManager({"binance": FakeExchange(has_credentials=True)}, FakeDatabase())
        statuses = []

        async def status_cb(task_id, status):
            statuses.append(status)

        manager.set_status_callback(status_cb)

        task = await manager.create_task(
            exchange="binance",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy="A",
            leverage=5,
        )

        await manager.start_task(task["id"])
        await _wait_until_no_active_tasks(manager)

        assert statuses[0]["state"] == "MONITORING"

    asyncio.run(scenario())


def test_start_task_failure_sends_error_status(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.task_manager.TradeExecutor", FakeExecutorFailure)

        db = FakeDatabase()
        manager = TaskManager({"binance": FakeExchange(has_credentials=True)}, db)
        statuses = []

        async def status_cb(task_id, status):
            statuses.append((task_id, status))

        manager.set_status_callback(status_cb)

        task = await manager.create_task(
            exchange="binance",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy="A",
            leverage=5,
        )

        await manager.start_task(task["id"])
        await _wait_until_no_active_tasks(manager)

        assert db.saved == []
        assert any(s["state"] == "ERROR" for _, s in statuses)

    asyncio.run(scenario())


def test_start_task_reconciles_income_even_for_failed_record(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.task_manager.TradeExecutor", FakeExecutorFailedRecord)
        original_sleep = asyncio.sleep

        async def fast_sleep(_seconds):
            await original_sleep(0)

        monkeypatch.setattr("executor.task_manager.asyncio.sleep", fast_sleep)

        db = FakeDatabase()
        manager = TaskManager({"bybit": FakeExchangeWithIncome(has_credentials=True)}, db)

        task = await manager.create_task(
            exchange="bybit",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy="A",
            leverage=5,
        )

        await manager.start_task(task["id"])
        await _wait_until_no_active_tasks(manager)

        assert len(db.saved) == 1
        saved = db.saved[0]
        assert saved.status == "FAILED"
        assert saved.pnl == 4.2
        assert saved.fee == -0.3
        assert saved.funding_paid == 0.8

    asyncio.run(scenario())


def test_start_task_logs_reconciliation_markers(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.task_manager.TradeExecutor", FakeExecutorSuccess)
        original_sleep = asyncio.sleep
        log_lines = []

        async def fast_sleep(_seconds):
            await original_sleep(0)

        def fake_info(message: str, *args):
            log_lines.append(message % args if args else message)

        monkeypatch.setattr("executor.task_manager.asyncio.sleep", fast_sleep)
        monkeypatch.setattr("executor.task_manager.logger.info", fake_info)

        db = FakeDatabase()
        manager = TaskManager({"bybit": FakeExchangeWithIncome(has_credentials=True)}, db)

        task = await manager.create_task(
            exchange="bybit",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy="A",
            leverage=5,
        )

        await manager.start_task(task["id"])
        await _wait_until_no_active_tasks(manager)

        assert any("RECON_START" in line for line in log_lines)
        assert any("RECON_DONE" in line for line in log_lines)

    asyncio.run(scenario())


def test_emergency_stop_stops_tasks_and_flattens_exchange():
    async def scenario():
        exchange = FakeExchange(has_credentials=True)
        manager = TaskManager({"binance": exchange}, FakeDatabase())

        task = await manager.create_task(
            exchange="binance",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy="A",
            leverage=5,
        )
        assert task["id"]
        assert len(manager.get_active_tasks()) == 1

        result = await manager.emergency_stop()

        assert result["stopped_tasks"] == 1
        assert "binance" in result["exchanges"]
        assert result["exchanges"]["binance"]["closed_positions"] == 1
        assert result["exchanges"]["binance"]["cancelled_symbols"] == 1
        assert exchange.last_symbol_quantities == {"ETHUSDT": 1.0}
        assert manager.get_active_tasks() == []
        assert exchange.emergency_calls == 1

    asyncio.run(scenario())


def test_emergency_stop_sums_quantities_by_symbol():
    async def scenario():
        exchange = FakeExchange(has_credentials=True)
        manager = TaskManager({"binance": exchange}, FakeDatabase())

        await manager.create_task(
            exchange="binance",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=1.25,
            funding_rate=0.01,
            strategy="A",
            leverage=5,
        )
        await manager.create_task(
            exchange="binance",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=2.75,
            funding_rate=0.02,
            strategy="B",
            leverage=10,
        )

        result = await manager.emergency_stop()

        assert result["stopped_tasks"] == 2
        assert exchange.last_symbol_quantities == {"ETHUSDT": 4.0}

    asyncio.run(scenario())


def test_emergency_stop_ignores_done_task_still_in_cleanup():
    async def scenario():
        exchange = FakeExchange(has_credentials=True)
        manager = TaskManager({"binance": exchange}, FakeDatabase())
        task = TradeTask(
            id="cleanup-task",
            exchange="binance",
            symbol="ETHUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.LIQUIDITY_CATCH,
            leverage=5,
        )
        task.state = TaskState.DONE
        running_cleanup_task = asyncio.create_task(asyncio.sleep(10))
        manager._active_tasks[task.id] = {
            "task": task,
            "executor": None,
            "asyncio_task": running_cleanup_task,
        }

        try:
            result = await manager.emergency_stop()
        finally:
            running_cleanup_task.cancel()
            try:
                await running_cleanup_task
            except asyncio.CancelledError:
                pass

        assert result["stopped_tasks"] == 0
        assert exchange.last_symbol_quantities == {}

    asyncio.run(scenario())
