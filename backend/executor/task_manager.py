"""Task manager — manages multiple parallel trading tasks."""

import asyncio
import logging
import uuid
from datetime import datetime
from typing import Callable, Optional, Any

from core.exchange_base import ExchangeAdapter
from executor.trade_executor import TradeExecutor
from storage.models import TradeTask, TaskState, EntryStrategy, TradeRecord
from storage.database import Database

logger = logging.getLogger(__name__)


LIQUIDITY_CATCH_STRATEGIES = {
    EntryStrategy.LIQUIDITY_CATCH,
    EntryStrategy.LIQUIDITY_CATCH_SIMPLE,
}
BYBIT_WALL_STRATEGIES = {
    EntryStrategy.BYBIT_WALL_LONG,
}
SDK_ADAPTIVE_STRATEGIES = {
    EntryStrategy.SDK_ADAPTIVE,
}


def _is_liquidity_catch_strategy(strategy: EntryStrategy) -> bool:
    return strategy in LIQUIDITY_CATCH_STRATEGIES


def _is_bybit_wall_strategy(strategy: EntryStrategy) -> bool:
    return strategy in BYBIT_WALL_STRATEGIES


def _is_sdk_adaptive_strategy(strategy: EntryStrategy) -> bool:
    return strategy in SDK_ADAPTIVE_STRATEGIES


class TaskManager:
    """Manages the lifecycle of multiple concurrent trading tasks.

    Each task runs in its own asyncio.Task with a dedicated TradeExecutor.
    Results are persisted to the database.
    """

    def __init__(self, exchanges: dict[str, ExchangeAdapter], db: Database):
        self._exchanges = exchanges
        self._db = db
        self._active_tasks: dict[str, dict] = {}  # task_id → {task, executor, asyncio_task}
        self._log_callback: Optional[Callable] = None
        self._status_callback: Optional[Callable] = None
        self._entry_funding_rate_lookup: Optional[Callable[[str, str], Optional[float]]] = None

    def set_log_callback(self, callback: Callable[[str, str], Any]):
        """Set callback for log messages → UI."""
        self._log_callback = callback

    def set_status_callback(self, callback: Callable[[str, dict], Any]):
        """Set callback for task status changes → UI."""
        self._status_callback = callback

    def set_entry_funding_rate_lookup(
        self,
        callback: Callable[[str, str], Optional[float]],
    ):
        """Set callback used to fetch the live funding rate before entry."""
        self._entry_funding_rate_lookup = callback

    def get_active_tasks(self) -> list[dict]:
        """Return list of active task summaries."""
        result = []
        for task_id, info in self._active_tasks.items():
            task: TradeTask = info["task"]
            result.append(task.to_dict())
        return result

    async def create_task(self, exchange: str, symbol: str,
                          t0_time: datetime, quantity: float,
                          funding_rate: float, strategy: str,
                          leverage: int, ff_pct: float = 0.0,
                          quantity_mode: str = "coin",
                          **kwargs) -> dict:
        """Create a new trading task (but don't start it yet).

        Returns task info dict.
        """
        task_id = str(uuid.uuid4())

        # Validate exchange
        if exchange not in self._exchanges:
            raise ValueError(f"Unknown exchange: {exchange}")
        if not symbol or not symbol.strip():
            raise ValueError("Symbol is required")
        if quantity <= 0:
            raise ValueError("Quantity must be greater than 0")
        if leverage < 1:
            raise ValueError("Leverage must be >= 1")
        if funding_rate <= 0:
            raise ValueError("Funding rate must be greater than 0")
        if ff_pct < 0:
            raise ValueError("FF must be >= 0")
        entry_strategy = EntryStrategy(strategy)
        if _is_liquidity_catch_strategy(entry_strategy) and str(exchange).lower() != "binance":
            raise ValueError("Liquidity Catch is Binance-only")
        if _is_bybit_wall_strategy(entry_strategy) and str(exchange).lower() != "bybit":
            raise ValueError("Wall strategy is Bybit-only")

        ex = self._exchanges[exchange]
        if not ex.has_credentials:
            raise ValueError(f"No API keys configured for {exchange}")

        # Get instrument info for tick size
        symbol = symbol.upper()
        info = await ex.get_exchange_info(symbol)
        tick_size = info.get("tick_size", 0.01) if info else 0.01
        quantity_mode = str(quantity_mode or "coin").lower()
        notional_usdt = None
        if quantity_mode == "usdt":
            notional_usdt = float(quantity)
            mark_price = await ex.get_mark_price(symbol)
            if not mark_price or mark_price <= 0:
                raise ValueError(f"Unable to get mark price for {symbol}")

            raw_qty = quantity / float(mark_price)
            step_size = info.get("step_size", 0.0) if info else 0.0
            quantity_precision = info.get("quantity_precision", 8) if info else 8
            if step_size and step_size > 0:
                quantity = round(raw_qty / step_size) * step_size
            else:
                quantity = raw_qty
            quantity = round(quantity, quantity_precision)
            if quantity <= 0:
                raise ValueError("Quantity must be greater than 0")
        elif quantity_mode != "coin":
            raise ValueError("Quantity mode must be coin or usdt")

        task = TradeTask(
            id=task_id,
            exchange=exchange,
            symbol=symbol,
            t0_time=t0_time,
            quantity=quantity,
            funding_rate=funding_rate,
            strategy=entry_strategy,
            leverage=leverage,
            ff_pct=ff_pct,
            notional_usdt=notional_usdt,
            tick_size=tick_size,
        )
        
        # Inject kwargs as attributes into TradeTask (for LC specific properties)
        for k, v in kwargs.items():
            setattr(task, k, v)

        self._active_tasks[task_id] = {
            "task": task,
            "executor": None,
            "asyncio_task": None,
        }

        logger.info(f"Task created: {task_id} [{task.instrument_label}]")
        return task.to_dict()

    async def add_task(self, task: TradeTask) -> bool:
        """Add a pre-created task and start it immediately."""
        if task.id in self._active_tasks:
            raise ValueError(f"Task ID already exists: {task.id}")

        if task.exchange not in self._exchanges:
            raise ValueError(f"Unknown exchange: {task.exchange}")
        if _is_liquidity_catch_strategy(task.strategy) and str(task.exchange).lower() != "binance":
            raise ValueError("Liquidity Catch is Binance-only")
        if _is_bybit_wall_strategy(task.strategy) and str(task.exchange).lower() != "bybit":
            raise ValueError("Wall strategy is Bybit-only")
        if not self._exchanges[task.exchange].has_credentials:
            raise ValueError(f"No API keys configured for {task.exchange}")
            
        # Deduplication check: (symbol, exchange, t0_time)
        for t_info in self._active_tasks.values():
            et = t_info["task"]
            if et.symbol == task.symbol and et.exchange == task.exchange and et.t0_time == task.t0_time:
                raise ValueError(f"Задача для {task.symbol} на это время уже запланирована")

        self._active_tasks[task.id] = {
            "task": task,
            "executor": None,
            "asyncio_task": None,
        }
        # Notify initial state to UI
        if self._status_callback:
            asyncio.create_task(self._status_callback(task.id, {
                "state": task.state.value,
                "symbol": task.symbol,
                "exchange": task.exchange,
                "instrument": task.instrument_label,
                "quantity": task.quantity,
                "funding_rate": task.funding_rate,
                "ff_pct": task.ff_pct,
                "notional_usdt": task.notional_usdt,
                "t0_time": task.t0_time.isoformat(),
            }))
        return await self.start_task(task.id)

    async def start_task(self, task_id: str) -> bool:
        """Start executing a task."""
        if task_id not in self._active_tasks:
            raise ValueError(f"Task not found: {task_id}")

        info = self._active_tasks[task_id]
        task: TradeTask = info["task"]

        if task.state != TaskState.IDLE:
            raise ValueError(f"Task {task_id} is already running ({task.state})")

        # ATOMIC START: Change state synchronously BEFORE create_task.
        # This prevents the race condition when two signals arrive for the same ID.
        task.state = TaskState.MONITORING
        if self._status_callback:
            asyncio.create_task(self._status_callback(task_id, {
                "state": task.state.value,
                "symbol": task.symbol,
                "exchange": task.exchange,
                "instrument": task.instrument_label,
                "quantity": task.quantity,
                "funding_rate": task.funding_rate,
                "ff_pct": task.ff_pct,
                "notional_usdt": task.notional_usdt,
                "t0_time": task.t0_time.isoformat(),
            }))

        exchange = self._exchanges[task.exchange]
        
        # Route logic to appropriate executor based on Strategy
        if _is_liquidity_catch_strategy(task.strategy):
            if str(task.exchange).lower() != "binance":
                raise ValueError("Liquidity Catch is Binance-only")
            from executor.lc_executor import LiquidityCatchExecutor
            executor_kwargs = {
                "task": task,
                "exchange": exchange,
                "db": self._db,
                "log_callback": self._log_callback,
                "status_callback": self._status_callback,
            }
            executor = LiquidityCatchExecutor(**executor_kwargs)
        elif _is_bybit_wall_strategy(task.strategy):
            if str(task.exchange).lower() != "bybit":
                raise ValueError("Wall strategy is Bybit-only")
            from executor.bybit_wall_executor import BybitWallExecutor
            executor_kwargs = {
                "task": task,
                "exchange": exchange,
                "db": self._db,
                "log_callback": self._log_callback,
                "status_callback": self._status_callback,
            }
            executor = BybitWallExecutor(**executor_kwargs)
        elif _is_sdk_adaptive_strategy(task.strategy):
            from executor.sdk_executor import SDKExecutor
            executor_kwargs = {
                "task": task,
                "exchange": exchange,
                "db": self._db,
                "log_callback": self._log_callback,
                "status_callback": self._status_callback,
            }
            executor = SDKExecutor(**executor_kwargs)
        else:
            executor_kwargs = {
                "task": task,
                "exchange": exchange,
                "log_callback": self._log_callback,
                "status_callback": self._status_callback,
            }
            if self._entry_funding_rate_lookup is not None:
                executor_kwargs["entry_funding_rate_lookup"] = self._entry_funding_rate_lookup
            executor = TradeExecutor(**executor_kwargs)

        info["executor"] = executor

        # Run in background
        async def _run():
            try:
                record = await executor.execute()
                
                # Fetch income from exchange after 10 seconds if trade occurred
                if (
                    record.status not in {"CANCELED", "NO_TRADE"}
                    and hasattr(exchange, "get_income_history")
                    and not getattr(record, "_post_trade_reconciled", False)
                    and any(value is None for value in (record.pnl, record.fee, record.funding_paid))
                ):
                    try:
                        logger.info(f"Task {task_id}: Waiting 10s for exchange income settlement...")
                        await asyncio.sleep(10.0)
                        
                        t0_ms = int(task.t0_time.timestamp() * 1000)
                        start_time_ms = max(t0_ms - 30000, 0)
                        recon_started_at = asyncio.get_running_loop().time()
                        logger.info(
                            "RECON_START task=%s instrument=%s start_time_ms=%s",
                            task_id[:8],
                            task.instrument_label,
                            start_time_ms,
                        )
                        income_data = await exchange.get_income_history(task.symbol, start_time_ms=start_time_ms)
                        
                        if income_data:
                            real_pnl = 0.0
                            fee = 0.0
                            funding_paid = 0.0
                            for row in income_data:
                                val = float(row.get("income", 0))
                                itype = row.get("incomeType", "")
                                if itype == "REALIZED_PNL":
                                    real_pnl += val
                                elif itype == "COMMISSION":
                                    fee += val
                                elif itype == "FUNDING_FEE":
                                    funding_paid += val
                                    
                            record.pnl = real_pnl
                            record.fee = fee
                            record.funding_paid = funding_paid
                            logger.info(f"Task {task_id} reconciliation: PnL={real_pnl:.4f}, Fee={fee:.4f}, Funding={funding_paid:.4f}")
                        logger.info(
                            "RECON_DONE task=%s instrument=%s rows=%s elapsed_ms=%s pnl=%s fee=%s funding=%s",
                            task_id[:8],
                            task.instrument_label,
                            len(income_data or []),
                            int((asyncio.get_running_loop().time() - recon_started_at) * 1000),
                            record.pnl,
                            record.fee,
                            record.funding_paid,
                        )
                    except Exception as e:
                        logger.error(f"Task {task_id} reconciliation failed: {e}")

                # Save to database if not canceled
                trade_id = None
                if record.status != "CANCELED":
                    trade_id = await self._db.save_trade(record)
                    record.id = trade_id

                # Notify status
                if self._status_callback:
                    await self._status_callback(task_id, {
                        "state": "DONE",
                        "symbol": task.symbol,
                        "exchange": task.exchange,
                        "instrument": task.instrument_label,
                        "status": record.status,
                        "pnl": record.pnl,
                        "fee": record.fee,
                        "funding_paid": record.funding_paid,
                        "trade_id": trade_id,
                    })

                return record
            except Exception as e:
                logger.error(f"Task {task_id} error: {e}")
                if self._status_callback:
                    await self._status_callback(task_id, {
                        "state": "ERROR",
                        "symbol": task.symbol,
                        "exchange": task.exchange,
                        "instrument": task.instrument_label,
                        "message": str(e),
                    })
            finally:
                # Clean up
                if task_id in self._active_tasks:
                    del self._active_tasks[task_id]

        info["asyncio_task"] = asyncio.create_task(_run())
        logger.info(f"Task started: {task_id} [{task.instrument_label}]")
        return True

    async def stop_task(self, task_id: str, flatten: bool = False) -> bool:
        """Cancel a running task."""
        if task_id not in self._active_tasks:
            raise ValueError(f"Task not found: {task_id}")

        info = self._active_tasks[task_id]
        task: TradeTask = info["task"]
        executor: TradeExecutor = info.get("executor")
        atask: asyncio.Task = info.get("asyncio_task")

        task_running = bool(atask and not atask.done())
        task_completed = bool(atask and atask.done()) or task.state == TaskState.DONE

        if task_completed:
            self._active_tasks.pop(task_id, None)
            logger.info(f"Task already completed: {task_id} [{task.instrument_label}]")
            return True

        if task_running and executor:
            executor.cancel()

        if task_running:
            atask.cancel()
        else:
            # Task was already completed or never started.
            self._active_tasks.pop(task_id, None)

        should_flatten = bool(flatten and not task_completed)

        if should_flatten and task.exchange in self._exchanges:
            try:
                await self._exchanges[task.exchange].emergency_flatten(
                    symbol_quantities={task.symbol: float(task.quantity)}
                )
            except Exception as e:
                logger.error(f"Stop-task flatten failed for {task.exchange}:{task.symbol}: {e}")

        # Cleanup will happen in the _run finally block
        logger.info(f"Task stop requested: {task_id} [{task.instrument_label}]")
        return True

    async def stop_all(self, flatten: bool = False):
        """Cancel all running tasks."""
        task_ids = list(self._active_tasks.keys())
        for task_id in task_ids:
            try:
                await self.stop_task(task_id, flatten=flatten)
            except Exception as e:
                logger.error(f"Error stopping task {task_id}: {e}")

    async def emergency_stop(self) -> dict:
        """Stop all tasks and request every exchange to flatten positions."""
        symbol_qty_by_exchange: dict[str, dict[str, float]] = {}
        stoppable_task_ids = []
        for info in self._active_tasks.values():
            task: TradeTask = info["task"]
            atask: asyncio.Task = info.get("asyncio_task")
            if task.state == TaskState.DONE or (atask and atask.done()):
                continue
            stoppable_task_ids.append(task.id)
            ex_map = symbol_qty_by_exchange.setdefault(task.exchange, {})
            ex_map[task.symbol] = ex_map.get(task.symbol, 0.0) + float(task.quantity)

        stopped_tasks = len(stoppable_task_ids)
        await self.stop_all(flatten=False)

        exchange_results = {}

        async def _flatten_one(name: str, exchange: ExchangeAdapter):
            try:
                symbol_quantities = symbol_qty_by_exchange.get(name, {})
                result = await exchange.emergency_flatten(
                    symbol_quantities=symbol_quantities
                )
            except Exception as e:
                logger.error(f"Emergency flatten failed for {name}: {e}")
                result = {"cancelled_symbols": 0, "closed_positions": 0, "errors": [str(e)]}
            exchange_results[name] = result

        await asyncio.gather(*[
            _flatten_one(name, exchange)
            for name, exchange in self._exchanges.items()
        ])

        return {
            "stopped_tasks": stopped_tasks,
            "exchanges": exchange_results,
        }
