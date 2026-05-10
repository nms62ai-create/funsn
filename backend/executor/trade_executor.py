"""Trade executor - executes one trade task end-to-end."""

import asyncio
import logging
import time
from collections import deque
from datetime import datetime, timezone, timedelta
from statistics import median
from typing import Callable, Optional, Any

from core.exchange_base import ExchangeAdapter
from executor.order_strategies import (
    calculate_aggressive_entry_price,
    calculate_entry_price,
    calculate_close_price,
    select_trade_reference_price,
)
from storage.models import (
    EntryStrategy,
    TradeTask,
    TaskState,
    OrderBookSnapshot,
    OrderResult,
    TradeRecord,
)
from config import AGGRESSIVE_ENTRY_MODE, WARMUP_SECONDS, ORDER_TIMEOUT_SECONDS
from config import (
    T0_CLOCK_SYNC_SAMPLES,
    T0_CLOCK_SYNC_SAMPLE_SPACING_MS,
    T0_MAX_SYNC_RTT_MS,
    T0_MAX_CLOCK_UNCERTAINTY_MS,
    T0_EARLY_ENTRY_SAFETY_MARGIN_MS,
)

logger = logging.getLogger(__name__)


class TradeExecutor:
    """Executes a single trading task through its full lifecycle."""

    def __init__(
        self,
        task: TradeTask,
        exchange: ExchangeAdapter,
        log_callback: Optional[Callable[[str, str], Any]] = None,
        status_callback: Optional[Callable[[str, dict], Any]] = None,
        entry_funding_rate_lookup: Optional[Callable[[str, str], Optional[float]]] = None,
    ):
        self._task = task
        self._exchange = exchange
        self._log_callback = log_callback
        self._status_callback = status_callback
        self._entry_funding_rate_lookup = entry_funding_rate_lookup

        # Current orderbook state
        self._best_bid: float = 0.0
        self._best_ask: float = 0.0
        self._orderbook_ready = False
        self._last_orderbook_ts_ms: Optional[int] = None
        self._recent_bids: deque[tuple[int, float]] = deque(maxlen=256)
        self._last_public_trade_ts_ms: Optional[int] = None
        self._last_public_trade_price: Optional[float] = None
        self._recent_public_trades: deque[tuple[int, float]] = deque(maxlen=512)

        # Order tracking
        self._sell_order_id: Optional[str] = None
        self._buy_order_id: Optional[str] = None
        self._sell_client_order_id: Optional[str] = None
        self._buy_client_order_id: Optional[str] = None
        self._sell_price: Optional[float] = None
        self._buy_price: Optional[float] = None
        self._sell_filled = asyncio.Event()
        self._buy_filled = asyncio.Event()
        self._sell_result: Optional[OrderResult] = None
        self._buy_result: Optional[OrderResult] = None
        self._pending_order_events: deque[dict] = deque(maxlen=32)

        # Result
        self._trade_record: Optional[TradeRecord] = None
        self._cancelled = False
        self._t0_reached = False
        self._t0_at: Optional[datetime] = None
        self._t0_perf: Optional[float] = None
        self._entry_submit_perf: Optional[float] = None
        self._close_submit_perf: Optional[float] = None
        self._clock_offset_ms: int = 0
        self._safe_clock_offset_ms: int = 0
        self._clock_diagnostics: dict[str, Any] = {}
        self._clock_quality: dict[str, Any] = {}
        self._clock_samples: list[dict[str, int]] = []
        self._configured_t0_ms: Optional[int] = None
        self._entry_funding_rate = float(task.funding_rate)
        self._entry_funding_source = "task"

    @property
    def task(self) -> TradeTask:
        return self._task

    @property
    def trade_record(self) -> Optional[TradeRecord]:
        return self._trade_record

    def cancel(self):
        """Request cancellation for this task."""
        self._cancelled = True

    def _exchange_now_ms(self) -> int:
        return int(time.time() * 1000) + int(self._clock_offset_ms)

    def _exchange_now_dt(self) -> datetime:
        return datetime.fromtimestamp(self._exchange_now_ms() / 1000, tz=timezone.utc)

    def _safe_exchange_now_ms(self) -> int:
        return int(time.time() * 1000) + int(self._safe_clock_offset_ms)

    def _log_extra(self) -> dict:
        return {"exchange_time_ms": self._exchange_now_ms()}

    def _exchange_delta_ms(self, exchange_ts_ms: Optional[int]) -> Optional[int]:
        if exchange_ts_ms is None or self._configured_t0_ms is None:
            return None
        return int(exchange_ts_ms) - int(self._configured_t0_ms)

    async def _sync_exchange_clock(self):
        sync_time = getattr(self._exchange, "sync_time", None)
        if callable(sync_time):
            try:
                await sync_time()
            except Exception:
                pass
        get_time_offset_ms = getattr(self._exchange, "get_time_offset_ms", None)
        if callable(get_time_offset_ms):
            try:
                self._clock_offset_ms = int(get_time_offset_ms())
                self._safe_clock_offset_ms = self._clock_offset_ms
                get_clock_diagnostics = getattr(self._exchange, "get_clock_diagnostics", None)
                if callable(get_clock_diagnostics):
                    try:
                        self._clock_diagnostics = dict(get_clock_diagnostics() or {})
                    except Exception:
                        self._clock_diagnostics = {}
                else:
                    self._clock_diagnostics = {
                        "exchange": self._task.exchange,
                        "offset_ms": self._clock_offset_ms,
                    }
                return
            except Exception:
                pass
        self._clock_offset_ms = int(getattr(self._exchange, "_time_offset_ms", 0) or 0)
        self._safe_clock_offset_ms = self._clock_offset_ms
        self._clock_diagnostics = {
            "exchange": self._task.exchange,
            "offset_ms": self._clock_offset_ms,
        }

    async def _run_clock_sync_samples(self, *, max_samples: int, spacing_ms: int) -> dict[str, Any]:
        samples: list[dict[str, int]] = []
        max_samples = max(1, int(max_samples))
        spacing_ms = max(0, int(spacing_ms))

        for sample_index in range(max_samples):
            await self._sync_exchange_clock()
            diagnostics = dict(self._clock_diagnostics or {})
            try:
                offset_ms = int(diagnostics.get("offset_ms", self._clock_offset_ms))
                sync_rtt_ms = int(diagnostics.get("sync_rtt_ms", 0) or 0)
            except Exception:
                offset_ms = int(self._clock_offset_ms)
                sync_rtt_ms = 0
            samples.append({
                "offset_ms": offset_ms,
                "sync_rtt_ms": sync_rtt_ms,
            })
            if sample_index < max_samples - 1 and spacing_ms > 0:
                await asyncio.sleep(spacing_ms / 1000.0)

        offsets = [sample["offset_ms"] for sample in samples]
        rtts = [sample["sync_rtt_ms"] for sample in samples]
        median_offset = int(round(median(offsets))) if offsets else int(self._clock_offset_ms)
        median_rtt = int(round(median(rtts))) if rtts else 0
        best_rtt = min(rtts) if rtts else 0
        worst_rtt = max(rtts) if rtts else 0
        offset_uncertainty_ms = max((abs(offset - median_offset) for offset in offsets), default=0)
        lower_bounds = [
            int(sample["offset_ms"] - (sample["sync_rtt_ms"] / 2) - T0_EARLY_ENTRY_SAFETY_MARGIN_MS)
            for sample in samples
        ]
        safe_offset_ms = min(lower_bounds) if lower_bounds else median_offset
        safe_offset_window_ms = max(lower_bounds) - min(lower_bounds) if lower_bounds else 0
        clock_uncertainty_ms = max(offset_uncertainty_ms, safe_offset_window_ms)

        self._clock_offset_ms = median_offset
        self._safe_clock_offset_ms = safe_offset_ms
        self._clock_samples = list(samples)
        merged = {
            **self._clock_diagnostics,
            "exchange": self._clock_diagnostics.get("exchange", self._task.exchange),
            "offset_ms": median_offset,
            "median_offset_ms": median_offset,
            "safe_offset_ms": safe_offset_ms,
            "sync_rtt_ms": median_rtt,
            "best_sync_rtt_ms": best_rtt,
            "worst_sync_rtt_ms": worst_rtt,
            "offset_uncertainty_ms": offset_uncertainty_ms,
            "safe_offset_window_ms": safe_offset_window_ms,
            "clock_uncertainty_ms": clock_uncertainty_ms,
            "sync_sample_count": len(samples),
            "early_entry_safety_margin_ms": T0_EARLY_ENTRY_SAFETY_MARGIN_MS,
        }
        self._clock_diagnostics = merged
        self._clock_quality = merged
        return merged

    def _clock_quality_gate(self) -> tuple[bool, str]:
        diagnostics = self._clock_quality or self._clock_diagnostics or {}
        sample_count = int(diagnostics.get("sync_sample_count", 0) or 0)
        sync_rtt_ms = int(diagnostics.get("sync_rtt_ms", 0) or 0)
        clock_uncertainty_ms = int(diagnostics.get("clock_uncertainty_ms", 0) or 0)

        if sample_count < 3:
            return False, f"insufficient_samples={sample_count}"
        if sync_rtt_ms > T0_MAX_SYNC_RTT_MS:
            return False, f"sync_rtt_ms={sync_rtt_ms}"
        if clock_uncertainty_ms > T0_MAX_CLOCK_UNCERTAINTY_MS:
            return False, f"clock_uncertainty_ms={clock_uncertainty_ms}"
        return True, "ok"

    async def _log(self, message: str, level: str = "INFO"):
        """Write log and forward to UI callback if provided."""
        ts = self._exchange_now_dt().strftime("%H:%M:%S.%f")[:-3]
        full_msg = f"[{ts}] [{self._task.id[:8]}] [{self._task.instrument_label}] {message}"
        logger.info(full_msg, extra=self._log_extra())
        if self._log_callback:
            try:
                await self._log_callback(full_msg, level)
            except Exception:
                pass

    def _log_nowait(self, message: str, level: str = "INFO"):
        """Log immediately and forward callback without blocking critical path."""
        ts = self._exchange_now_dt().strftime("%H:%M:%S.%f")[:-3]
        full_msg = f"[{ts}] [{self._task.id[:8]}] [{self._task.instrument_label}] {message}"
        logger.info(full_msg, extra=self._log_extra())
        if self._log_callback:
            try:
                asyncio.create_task(self._log_callback(full_msg, level))
            except Exception:
                pass

    def _set_state(self, state: TaskState):
        self._task.state = state
        if self._status_callback:
            asyncio.create_task(self._status_callback(self._task.id, {
                "state": state.value,
                "exchange": self._task.exchange,
                "symbol": self._task.symbol,
                "instrument": self._task.instrument_label,
                "quantity": self._task.quantity,
                "funding_rate": self._task.funding_rate,
                "ff_pct": self._task.ff_pct,
                "notional_usdt": self._task.notional_usdt,
                "t0_time": self._task.t0_time.isoformat(),
            }))

    def _elapsed_ms(self, started_at: Optional[float]) -> Optional[int]:
        if started_at is None:
            return None
        return int((time.perf_counter() - started_at) * 1000)

    def _optimistic_fill_enabled(self) -> bool:
        return str(self._task.exchange).lower() == "binance"

    def _resolve_entry_funding_rate(self) -> float:
        """Capture the latest live funding rate for entry logic, if available."""
        live_rate: Optional[float] = None
        if self._entry_funding_rate_lookup:
            try:
                live_rate = self._entry_funding_rate_lookup(
                    self._task.exchange,
                    self._task.symbol,
                )
            except Exception:
                live_rate = None

        if live_rate is not None:
            self._entry_funding_rate = float(abs(live_rate))
            self._entry_funding_source = "monitor"
        else:
            self._entry_funding_rate = float(self._task.funding_rate)
            self._entry_funding_source = "task"
        return self._entry_funding_rate

    def _recent_trade_low(self, window_ms: int, now_ms: int) -> Optional[float]:
        window_start = now_ms - window_ms
        window_prices = [
            price for ts, price in self._recent_public_trades if ts >= window_start
        ]
        if not window_prices:
            return None
        return min(window_prices)

    def _order_matches(self, side: str, order_id: str, client_order_id: str) -> bool:
        if side == "SELL":
            return bool(
                (self._sell_order_id and order_id == self._sell_order_id)
                or (self._sell_client_order_id and client_order_id == self._sell_client_order_id)
            )
        return bool(
            (self._buy_order_id and order_id == self._buy_order_id)
            or (self._buy_client_order_id and client_order_id == self._buy_client_order_id)
        )

    def _apply_fill_event(
        self,
        *,
        side: str,
        order_id: str,
        client_order_id: str,
        status: str,
        filled_price: float,
        filled_qty: float,
        event_ms: Optional[int],
        trade_ms: Optional[int],
    ) -> bool:
        if not self._order_matches(side, order_id, client_order_id):
            return False

        exchange_fill_delta_ms = self._exchange_delta_ms(
            trade_ms if trade_ms is not None else event_ms
        )
        exchange_event_delta_ms = self._exchange_delta_ms(event_ms)

        if side == "SELL" and status == "FILLED":
            logger.info(
                "SELL_FILL_LATENCY task=%s instrument=%s since_t0_ms=%s since_submit_ms=%s event_ms=%s trade_ms=%s configured_t0_ms=%s exchange_event_delta_ms=%s exchange_fill_delta_ms=%s",
                self._task.id[:8],
                self._task.instrument_label,
                self._elapsed_ms(self._t0_perf),
                self._elapsed_ms(self._entry_submit_perf),
                event_ms,
                trade_ms,
                self._configured_t0_ms,
                exchange_event_delta_ms,
                exchange_fill_delta_ms,
                extra=self._log_extra(),
            )
            self._sell_result = OrderResult(
                order_id=order_id,
                status="FILLED",
                filled_price=filled_price,
                filled_qty=filled_qty,
                timestamp=self._exchange_now_ms(),
                client_order_id=client_order_id,
                exchange_update_time=event_ms,
                transact_time=trade_ms,
            )
            self._sell_filled.set()
            return True

        if side == "BUY" and status == "FILLED":
            logger.info(
                "BUY_FILL_LATENCY task=%s instrument=%s since_t0_ms=%s since_submit_ms=%s event_ms=%s trade_ms=%s configured_t0_ms=%s exchange_event_delta_ms=%s exchange_fill_delta_ms=%s",
                self._task.id[:8],
                self._task.instrument_label,
                self._elapsed_ms(self._t0_perf),
                self._elapsed_ms(self._close_submit_perf),
                event_ms,
                trade_ms,
                self._configured_t0_ms,
                exchange_event_delta_ms,
                exchange_fill_delta_ms,
                extra=self._log_extra(),
            )
            self._buy_result = OrderResult(
                order_id=order_id,
                status="FILLED",
                filled_price=filled_price,
                filled_qty=filled_qty,
                timestamp=self._exchange_now_ms(),
                client_order_id=client_order_id,
                exchange_update_time=event_ms,
                transact_time=trade_ms,
            )
            self._buy_filled.set()
            return True

        return False

    def _drain_pending_order_events(self) -> None:
        if not self._pending_order_events:
            return
        remaining: deque[dict] = deque(maxlen=32)
        while self._pending_order_events:
            event = self._pending_order_events.popleft()
            matched = self._apply_fill_event(**event)
            if not matched:
                remaining.append(event)
        self._pending_order_events = remaining

    def _bind_submitted_order(self, side: str, result: OrderResult, price: float) -> None:
        order_id = result.order_id or ""
        client_order_id = result.client_order_id or ""
        if side == "SELL":
            self._sell_order_id = order_id
            self._sell_client_order_id = client_order_id
            self._sell_price = price
        else:
            self._buy_order_id = order_id
            self._buy_client_order_id = client_order_id
            self._buy_price = price
        self._drain_pending_order_events()

    async def _on_orderbook(self, snapshot: OrderBookSnapshot):
        self._best_bid = snapshot.best_bid
        self._best_ask = snapshot.best_ask
        self._orderbook_ready = True
        snapshot_ts = int(snapshot.timestamp or self._exchange_now_ms())
        self._last_orderbook_ts_ms = snapshot_ts
        self._recent_bids.append((snapshot_ts, snapshot.best_bid))
        if not self._optimistic_fill_enabled():
            return
        
        # --- Optimistic Fill Projection ---
        # If we have a SELL order at price P, and Best Bid >= P -> we are likely filled.
        if self._sell_order_id and self._sell_price and not self._sell_filled.is_set():
            if self._best_bid >= self._sell_price:
                # Projected fill! Set results before official confirmation.
                if not self._sell_result:
                    self._sell_result = OrderResult(
                        order_id=self._sell_order_id,
                        status="FILLED",
                        filled_price=self._sell_price,
                        filled_qty=self._task.quantity,
                        timestamp=self._exchange_now_ms(),
                    )
                self._sell_filled.set()
                # Run log in background to not block stream
                asyncio.create_task(self._log("⚡ SELL спроецирован по стакану (Optimistic Fill)", "DEBUG"))

        # Same for BUY closing (optional)
        if self._buy_order_id and self._buy_price and not self._buy_filled.is_set():
            if self._best_ask <= self._buy_price and self._best_ask > 0:
                if not self._buy_result:
                    self._buy_result = OrderResult(
                        order_id=self._buy_order_id,
                        status="FILLED",
                        filled_price=self._buy_price,
                        filled_qty=self._task.quantity,
                        timestamp=self._exchange_now_ms(),
                    )
                self._buy_filled.set()
                asyncio.create_task(self._log("⚡ BUY спроецирован по стакану (Optimistic Fill)", "DEBUG"))

    async def _on_market_trade(self, data: dict):
        """Track recent public trades for trade-aware entry pricing."""
        if data.get("symbol") != self._task.symbol:
            return

        try:
            trade_ts = int(data.get("timestamp") or self._exchange_now_ms())
            trade_price = float(data.get("price"))
        except (TypeError, ValueError):
            return

        self._last_public_trade_ts_ms = trade_ts
        self._last_public_trade_price = trade_price
        self._recent_public_trades.append((trade_ts, trade_price))

    async def _on_user_data(self, data: dict):
        """Handle user-data WebSocket updates for fills."""
        if data.get("e") != "ORDER_TRADE_UPDATE":
            return

        order_data = data.get("o", {})
        
        # --- Multi-task Protection ---
        # Ensure this event is for our symbol. 
        # Without this, parallel tasks might misinterpret each other's fills.
        symbol = order_data.get("s")
        if symbol != self._task.symbol:
            return

        order_id = str(order_data.get("i", ""))
        client_order_id = str(order_data.get("c", ""))
        status = order_data.get("X", "")
        filled_price = float(order_data.get("ap", 0))
        filled_qty = float(order_data.get("z", 0))
        event_ms = data.get("E")
        trade_ms = order_data.get("T")

        logger.info(
            "ORDER_EVENT task=%s instrument=%s status=%s order_id=%s client_order_id=%s event_ms=%s trade_ms=%s configured_t0_ms=%s exchange_event_delta_ms=%s exchange_trade_delta_ms=%s",
            self._task.id[:8],
            self._task.instrument_label,
            status,
            order_id,
            client_order_id,
            event_ms,
            trade_ms,
            self._configured_t0_ms,
            self._exchange_delta_ms(event_ms),
            self._exchange_delta_ms(trade_ms),
            extra=self._log_extra(),
        )

        if self._apply_fill_event(
            side="SELL",
            order_id=order_id,
            client_order_id=client_order_id,
            status=status,
            filled_price=filled_price,
            filled_qty=filled_qty,
            event_ms=event_ms,
            trade_ms=trade_ms,
        ):
            return
        if self._apply_fill_event(
            side="BUY",
            order_id=order_id,
            client_order_id=client_order_id,
            status=status,
            filled_price=filled_price,
            filled_qty=filled_qty,
            event_ms=event_ms,
            trade_ms=trade_ms,
        ):
            return

        if status in ("FILLED", "PARTIALLY_FILLED"):
            self._pending_order_events.append({
                "side": "SELL" if not self._sell_filled.is_set() else "BUY",
                "order_id": order_id,
                "client_order_id": client_order_id,
                "status": status,
                "filled_price": filled_price,
                "filled_qty": filled_qty,
                "event_ms": event_ms,
                "trade_ms": trade_ms,
            })

    async def _wait_until(self, target: datetime, *, use_safe_clock: bool = False):
        """Sleep until target UTC datetime with millisecond precision."""
        target_ts = target.timestamp()
        
        while not self._cancelled:
            now_ms = self._safe_exchange_now_ms() if use_safe_clock else self._exchange_now_ms()
            now = now_ms / 1000
            rem = target_ts - now
            
            if rem <= 0:
                return
            
            # Strategy:
            # 1. > 50ms: sleep normally but stop 20ms early
            if rem > 0.050:
                await asyncio.sleep(rem - 0.020)
            # 2. 5ms to 50ms: sleep in 1ms increments to keep event loop responsive
            elif rem > 0.005:
                await asyncio.sleep(0.001)
            # 3. < 5ms: busy wait (no yield) for maximum precision
            else:
                while ((self._safe_exchange_now_ms() if use_safe_clock else self._exchange_now_ms()) / 1000) < target_ts:
                    if self._cancelled:
                        raise asyncio.CancelledError("Trade cancelled during hot-wait")
                return

        raise asyncio.CancelledError("Trade cancelled by user")

    async def _wait_for_orderbook_until(self, deadline: datetime) -> bool:
        """Poll until orderbook is ready or deadline reached."""
        while not self._orderbook_ready and not self._cancelled:
            now = self._exchange_now_dt()
            if now >= deadline:
                break
            await asyncio.sleep(min(0.1, max((deadline - now).total_seconds(), 0)))
        return self._orderbook_ready

    async def _wait_for_fill_with_polling(self, order_id: str, ws_event: asyncio.Event, timeout: float) -> Optional[OrderResult]:
        """Actively polls REST API every 0.4s while waiting for WS event to mitigate Binance WS lag."""
        start_time = time.time()
        await self._sync_exchange_clock()
        order_status_fn = getattr(self._exchange, "get_order_status", None)
        
        while time.time() - start_time < timeout:
            if self._cancelled:
                break
                
            try:
                await asyncio.wait_for(ws_event.wait(), timeout=0.4)
                return None  # Handled by WS
            except asyncio.TimeoutError:
                pass
                
            if self._cancelled:
                break
            
            if order_id and callable(order_status_fn):
                res = await order_status_fn(self._task.symbol, order_id)
                if res and res.status in ("FILLED", "PARTIALLY_FILLED", "CANCELED", "REJECTED", "EXPIRED"):
                    return res
                    
        return None

    async def _resolve_market_close_fill(
        self,
        result: OrderResult,
        *,
        bind_price: float,
        timeout: float = 1.0,
    ) -> OrderResult:
        """Wait briefly for a fallback market-close order to produce a real fill."""
        if result.status != "NEW":
            return result

        self._bind_submitted_order("BUY", result, bind_price)
        confirmed = await self._wait_for_fill_with_polling(
            result.order_id or "",
            self._buy_filled,
            timeout=max(timeout, 0.05),
        )

        if self._buy_filled.is_set() and self._buy_result:
            return self._buy_result
        if confirmed and confirmed.status in ("FILLED", "PARTIALLY_FILLED"):
            return confirmed
        return result

    async def _ensure_orderbook_ready_before_t0(self, t0: datetime) -> bool:
        """Ensure orderbook snapshot exists, retrying at T0-4/-3/-2/-1 seconds."""
        now = self._exchange_now_dt()
        t0_minus_4 = t0 - timedelta(seconds=4)
        initial_deadline = min(now + timedelta(seconds=5), t0_minus_4)
        if initial_deadline > now:
            ready = await self._wait_for_orderbook_until(initial_deadline)
            if ready:
                return True

        for sec_left in [4, 3, 2, 1]:
            if self._orderbook_ready:
                return True

            checkpoint = t0 - timedelta(seconds=sec_left)
            now = self._exchange_now_dt()
            if now < checkpoint:
                await self._wait_until(checkpoint)

            if self._orderbook_ready:
                return True

            await self._log(
                f"⚠️ Стакан не получен, повторная попытка за {sec_left} сек до T0",
                "WARNING",
            )

            try:
                await self._exchange.disconnect_orderbook(self._task.symbol)
            except Exception:
                pass

            try:
                await self._exchange.connect_orderbook(self._task.symbol, self._on_orderbook)
            except Exception as e:
                await self._log(f"⚠️ Ошибка переподключения стакана: {e}", "WARNING")
                continue

            # Give WS stream a short chance to deliver first snapshot.
            await self._wait_for_orderbook_until(
                self._exchange_now_dt() + timedelta(milliseconds=400)
            )

        return self._orderbook_ready

    async def execute(self) -> TradeRecord:
        start_time = time.time()
        record = None
        try:
            record = await self._execute_inner(start_time)
        except asyncio.CancelledError:
            await self._log("Задача отменена пользователем", "WARNING")
            await self._cleanup()
            record = self._make_record("CANCELED", start_time, note="Cancelled by user")
        except Exception as e:
            await self._log(f"Критическая ошибка: {e}", "ERROR")
            await self._cleanup()
            record = self._make_record("FAILED", start_time, note=str(e))

        if self._t0_reached:
            try:
                await self._post_t0_safety_check()
            except Exception as e:
                await self._log(f"⚠️ Safety-check ошибка: {e}", "WARNING")

        return record

    async def _post_t0_safety_check(self):
        """At T0+10s verify no residual orders/positions remain for this task symbol."""
        if not self._t0_at:
            return

        exposure_fn = getattr(self._exchange, "get_symbol_exposure", None)
        if not callable(exposure_fn):
            return

        check_at = self._t0_at + timedelta(seconds=10)
        delay = (check_at - self._exchange_now_dt()).total_seconds()
        if delay > 0:
            await asyncio.sleep(delay)

        exposure = await exposure_fn(self._task.symbol)
        if not exposure:
            await self._log("⚠️ Safety-check: не удалось получить состояние ордеров/позиции", "WARNING")
            return

        open_orders = int(exposure.get("open_orders", 0) or 0)
        try:
            position_qty = float(exposure.get("position_qty", 0) or 0.0)
        except Exception:
            position_qty = 0.0

        if open_orders == 0 and abs(position_qty) < 1e-12:
            await self._log("✅ Фандинг отработан, все задачи закрыты", "SUCCESS")
            return

        await self._log(
            f"⚠️ Safety-check: обнаружены остатки (ордера={open_orders}, позиция={position_qty}), выполняю принудительное закрытие",
            "WARNING",
        )

        if open_orders > 0:
            await self._exchange.cancel_all_orders(self._task.symbol)

        if abs(position_qty) > 1e-12:
            side = "BUY" if position_qty < 0 else "SELL"
            await self._exchange.market_close(
                self._task.symbol,
                side,
                abs(position_qty),
                suppress_reduceonly_reject_log=True,
            )

        exposure_after = await exposure_fn(self._task.symbol)
        if exposure_after:
            open_orders_after = int(exposure_after.get("open_orders", 0) or 0)
            try:
                position_qty_after = float(exposure_after.get("position_qty", 0) or 0.0)
            except Exception:
                position_qty_after = 0.0
        else:
            open_orders_after = -1
            position_qty_after = 1.0

        if open_orders_after == 0 and abs(position_qty_after) < 1e-12:
            await self._log("✅ Safety-check выполнен: остатки сняты, система в ожидании указаний", "SUCCESS")
        else:
            await self._log(
                f"⚠️ Safety-check завершен с остатками (ордера={open_orders_after}, позиция={position_qty_after})",
                "WARNING",
            )

    async def _execute_inner(self, start_time: float) -> TradeRecord:
        t = self._task
        t0 = t.t0_time.replace(tzinfo=timezone.utc) if t.t0_time.tzinfo is None else t.t0_time
        self._configured_t0_ms = int(t0.timestamp() * 1000)
        start_time = time.time()
        await self._sync_exchange_clock()
        await self._log(
            "CLOCK_SYNC: "
            f"exchange={self._clock_diagnostics.get('exchange', t.exchange)} "
            f"offset_ms={self._clock_diagnostics.get('offset_ms', self._clock_offset_ms)} "
            f"sync_rtt_ms={self._clock_diagnostics.get('sync_rtt_ms', '-') } "
            f"server_time_ms={self._clock_diagnostics.get('server_time_ms', '-') }"
        )

        # Phase 0: Ранняя настройка (леверидж, маржа)
        # Делаем сразу, чтобы не забивать REST-лимиты перед T0
        await self._log(f"Настройка аккаунта: {t.leverage}x CROSS")
        await asyncio.gather(
            self._exchange.set_margin_type(t.symbol, "CROSSED"),
            self._exchange.set_leverage(t.symbol, t.leverage),
            return_exceptions=True
        )

        # Phase 1: Ожидание начала основного прогрева
        warmup_dt = t0 - timedelta(seconds=WARMUP_SECONDS)
        now = self._exchange_now_dt()
        if warmup_dt > now:
            await self._wait_until(warmup_dt)

        # Phase 2: Прогрев каналов (WebSocket)
        self._set_state(TaskState.WARMUP)
        await self._log("🔥 Прогрев каналов начат")

        # Open all low-latency channels before T0.
        warmup_tasks = [
            self._exchange.connect_orderbook(t.symbol, self._on_orderbook),
            self._exchange.connect_user_data(self._on_user_data),
            self._exchange.prepare_trading_channel(t.symbol),
        ]
        connect_market_trades = getattr(self._exchange, "connect_market_trades", None)
        if callable(connect_market_trades):
            warmup_tasks.append(connect_market_trades(t.symbol, self._on_market_trade))
        await asyncio.gather(*warmup_tasks)

        if not await self._ensure_orderbook_ready_before_t0(t0):
            await self._log("ОШИБКА: Стакан не получен за 5 сек", "ERROR")
            await self._cleanup()
            return self._make_record("FAILED", start_time, note="Orderbook timeout")

        await self._log(
            f"Стакан: bid={self._best_bid} ask={self._best_ask} "
            f"spread={self._best_ask - self._best_bid:.6f}"
        )

        entry_funding_snapshot_at = t0 - timedelta(seconds=15)
        now = self._exchange_now_dt()
        if now < entry_funding_snapshot_at:
            await self._wait_until(entry_funding_snapshot_at)
        self._resolve_entry_funding_rate()

        final_clock_sync_at = t0 - timedelta(seconds=2)
        now = self._exchange_now_dt()
        if now < final_clock_sync_at:
            await self._wait_until(final_clock_sync_at)
        await self._run_clock_sync_samples(
            max_samples=T0_CLOCK_SYNC_SAMPLES,
            spacing_ms=T0_CLOCK_SYNC_SAMPLE_SPACING_MS,
        )
        self._log_nowait(
            "T0_CLOCK_SYNC: "
            f"exchange={self._clock_diagnostics.get('exchange', t.exchange)} "
            f"offset_ms={self._clock_diagnostics.get('offset_ms', self._clock_offset_ms)} "
            f"median_offset_ms={self._clock_diagnostics.get('median_offset_ms', self._clock_offset_ms)} "
            f"safe_offset_ms={self._clock_diagnostics.get('safe_offset_ms', self._safe_clock_offset_ms)} "
            f"sync_rtt_ms={self._clock_diagnostics.get('sync_rtt_ms', '-') } "
            f"best_sync_rtt_ms={self._clock_diagnostics.get('best_sync_rtt_ms', '-') } "
            f"worst_sync_rtt_ms={self._clock_diagnostics.get('worst_sync_rtt_ms', '-') } "
            f"offset_uncertainty_ms={self._clock_diagnostics.get('offset_uncertainty_ms', '-') } "
            f"safe_offset_window_ms={self._clock_diagnostics.get('safe_offset_window_ms', '-') } "
            f"clock_uncertainty_ms={self._clock_diagnostics.get('clock_uncertainty_ms', '-') } "
            f"sync_sample_count={self._clock_diagnostics.get('sync_sample_count', 0)} "
            f"early_entry_safety_margin_ms={self._clock_diagnostics.get('early_entry_safety_margin_ms', T0_EARLY_ENTRY_SAFETY_MARGIN_MS)} "
            f"server_time_ms={self._clock_diagnostics.get('server_time_ms', '-') }"
        )
        is_clock_quality_ok, clock_gate_reason = self._clock_quality_gate()
        if not is_clock_quality_ok:
            await self._log(
                "CLOCK_QUALITY_GATE: "
                f"skip trade because {clock_gate_reason} "
                f"(sync_rtt_ms={self._clock_diagnostics.get('sync_rtt_ms', '-')}, "
                f"clock_uncertainty_ms={self._clock_diagnostics.get('clock_uncertainty_ms', '-')}, "
                f"sync_sample_count={self._clock_diagnostics.get('sync_sample_count', 0)})",
                "WARNING",
            )
            await self._cleanup()
            return self._make_record("NO_TRADE", start_time, note=f"Clock quality gate: {clock_gate_reason}")
        if (
            int(self._clock_diagnostics.get("sync_rtt_ms", 0) or 0) > 120
            or int(self._clock_diagnostics.get("clock_uncertainty_ms", 0) or 0) > 30
        ):
            await self._log(
                "CLOCK_QUALITY_WARN: "
                f"proceed with degraded timing "
                f"(sync_rtt_ms={self._clock_diagnostics.get('sync_rtt_ms', '-')}, "
                f"clock_uncertainty_ms={self._clock_diagnostics.get('clock_uncertainty_ms', '-')}, "
                f"safe_offset_ms={self._clock_diagnostics.get('safe_offset_ms', self._safe_clock_offset_ms)}, "
                f"sync_sample_count={self._clock_diagnostics.get('sync_sample_count', 0)})",
                "WARNING",
            )
        await self._wait_until(t0, use_safe_clock=True)
        self._t0_reached = True
        self._t0_at = t0
        self._t0_perf = time.perf_counter()
        self._log_nowait(
            f"T0_MARK: configured_t0_ms={self._configured_t0_ms} epoch_ms={self._exchange_now_ms()} local_clock_delta_ms={self._exchange_delta_ms(self._exchange_now_ms())} best_bid={self._best_bid} best_ask={self._best_ask}"
        )

        # Phase 3: place entry SELL
        self._set_state(TaskState.EXECUTING)

        entry_diag = None
        if t.strategy == EntryStrategy.MID_SPREAD:
            now_ms = self._exchange_now_ms()
            book_age_ms = max(0, now_ms - int(self._last_orderbook_ts_ms or now_ms))
            last_trade_age_ms = (
                max(0, now_ms - int(self._last_public_trade_ts_ms))
                if self._last_public_trade_ts_ms is not None
                else None
            )
            trade_low_250 = self._recent_trade_low(250, now_ms)
            trade_low_500 = self._recent_trade_low(500, now_ms)
            trade_low_1000 = self._recent_trade_low(1000, now_ms)
            trade_low_15000 = self._recent_trade_low(15000, now_ms)
            signal_ages = [book_age_ms]
            if last_trade_age_ms is not None:
                signal_ages.append(last_trade_age_ms)
            signal_age_ms = min(signal_ages) if signal_ages else book_age_ms
            trade_reference_price = select_trade_reference_price(
                best_bid=self._best_bid,
                trade_low_250=trade_low_250,
                trade_low_500=trade_low_500,
                trade_low_1000=trade_low_1000,
                trade_low_15000=trade_low_15000,
                last_trade_price=self._last_public_trade_price,
                last_trade_age_ms=last_trade_age_ms,
                signal_age_ms=signal_age_ms,
                mode=AGGRESSIVE_ENTRY_MODE,
            )
            entry_price, entry_diag = calculate_aggressive_entry_price(
                self._best_bid,
                self._best_ask,
                t.tick_size,
                funding_rate=self._entry_funding_rate,
                ff_pct=t.ff_pct,
                trade_reference_price=trade_reference_price,
                recent_bids=list(self._recent_bids),
                now_ms=now_ms,
                book_age_ms=book_age_ms,
                signal_age_ms=signal_age_ms,
                mode=AGGRESSIVE_ENTRY_MODE,
            )
            self._log_nowait(
                "ENTRY_OFFSET_CALC: "
                f"strategy=A mode={entry_diag['mode']} offset_ticks={entry_diag['offset_ticks']} "
                f"spread_ticks={entry_diag['spread_ticks']} "
                f"spread_component_ticks={entry_diag['spread_component_ticks']} "
                f"move_250_ticks={entry_diag['move_250_ticks']} "
                f"move_500_ticks={entry_diag['move_500_ticks']} "
                f"move_500_component_ticks={entry_diag['move_500_component_ticks']} "
                f"move_1000_ticks={entry_diag['move_1000_ticks']} "
                f"move_1000_component_ticks={entry_diag['move_1000_component_ticks']} "
                f"move_15000_ticks={entry_diag['move_15000_ticks']} "
                f"move_15000_component_ticks={entry_diag['move_15000_component_ticks']} "
                f"stale_penalty_ticks={entry_diag['stale_penalty_ticks']} "
                f"stale_extra_ticks={entry_diag['stale_extra_ticks']} "
                f"entry_funding_rate={self._entry_funding_rate} "
                f"entry_funding_source={self._entry_funding_source} "
                f"ff_pct={entry_diag.get('ff_pct', 0.0)} "
                f"ff_ticks={entry_diag.get('ff_ticks', 0)} "
                f"book_age_ms={book_age_ms} "
                f"signal_age_ms={entry_diag['signal_age_ms']} "
                f"trade_ref_price={entry_diag['reference_price']} "
                f"trade_low_250={trade_low_250} "
                f"trade_low_500={trade_low_500} "
                f"trade_low_1000={trade_low_1000} "
                f"trade_low_15000={trade_low_15000} "
                f"last_trade_price={self._last_public_trade_price} "
                f"last_trade_age_ms={last_trade_age_ms}"
            )
        else:
            entry_price = calculate_entry_price(
                t.strategy, self._best_bid, self._best_ask, t.tick_size
            )

        # 1. Place order (latency CRITICAL)
        # We don't await log here to avoid DB/WS blocking latency in T0
        self._log_nowait(f">>>> ВЫСТРЕЛ: {t.symbol} SELL {entry_price}")
        self._log_nowait(
            f"ENTRY_SUBMIT_START: strategy={t.strategy.value} side=SELL "
            f"price={entry_price} qty={t.quantity}"
        )
        
        self._entry_submit_perf = time.perf_counter()
        start_ts = time.perf_counter()
        sell_result = await self._exchange.place_limit_order(
            t.symbol, "SELL", entry_price, t.quantity
        )
        rtt_ms = int((time.perf_counter() - start_ts) * 1000)
        self._bind_submitted_order("SELL", sell_result, entry_price)
        self._log_nowait(
            f"ENTRY_SUBMIT_DONE: status={sell_result.status} "
            f"order_id={sell_result.order_id or '-'} source={getattr(sell_result, '_source', '-') } "
            f"rtt_ms={rtt_ms} since_t0_ms={self._elapsed_ms(self._t0_perf)} "
            f"configured_t0_ms={self._configured_t0_ms} local_ack_delta_ms={self._exchange_delta_ms(self._exchange_now_ms())}"
        )

        # 2. Log result (after receiving confirmation)
        self._log_nowait(
            f"⚡ T0! Стратегия {t.strategy.value}: "
            f"bid={self._best_bid} ask={self._best_ask} -> "
            f"вход={entry_price} [Ответ за {rtt_ms}мс]"
        )

        if sell_result.status == "ERROR":
            await self._log("ОШИБКА: Ордер на продажу не размещен", "ERROR")
            await self._cleanup()
            return self._make_record("FAILED", start_time, note="Order placement failed")

        self._log_nowait(
            f"Лимитка SELL: {entry_price} x {t.quantity} "
            f"(id: {sell_result.order_id})"
        )

        if sell_result.status == "FILLED":
            self._sell_result = sell_result
            self._sell_filled.set()

        self._set_state(TaskState.WAITING_FILL)
        
        confirmed_sell = await self._wait_for_fill_with_polling(self._sell_order_id, self._sell_filled, ORDER_TIMEOUT_SECONDS)
        
        if not self._sell_filled.is_set():
            if confirmed_sell and confirmed_sell.status == "FILLED":
                self._sell_result = confirmed_sell
                self._sell_filled.set()
                self._log_nowait("⚠️ SELL подтвержден ускоренным REST поллингом", "WARNING")
            elif (
                confirmed_sell
                and confirmed_sell.status == "PARTIALLY_FILLED"
                and (confirmed_sell.filled_qty or 0) > 0
            ):
                close_qty = float(confirmed_sell.filled_qty)
                self._log_nowait(
                    f"⚠️ SELL частично исполнен ({close_qty}), аварийное закрытие по рынку",
                    "WARNING",
                )
                market_result = await self._exchange.market_close(t.symbol, "BUY", close_qty)
                await self._exchange.cancel_all_orders(t.symbol)
                await self._cleanup()

                if market_result.status == "ERROR":
                    await self._log(
                        "ОШИБКА: Частично исполненная позиция не закрыта по рынку",
                        "ERROR",
                    )
                    return self._make_record(
                        "FAILED",
                        start_time,
                        entry=confirmed_sell.filled_price or entry_price,
                        note="Market close failed after partial SELL fill",
                    )

                m_price = market_result.filled_price or confirmed_sell.filled_price or entry_price
                entry_for_pnl = confirmed_sell.filled_price or entry_price
                pnl = (entry_for_pnl - m_price) * close_qty
                return self._make_record(
                    "PARTIAL",
                    start_time,
                    entry=entry_for_pnl,
                    close=m_price,
                    pnl=pnl,
                )
            else:
                await self._exchange.cancel_all_orders(t.symbol)
                await self._log("ℹ️ Сделка не состоялась: ордер не исполнен", "INFO")
                await self._cleanup()
                return self._make_record("NO_TRADE", start_time, note="Limit not filled")

        fill_price = self._sell_result.filled_price or entry_price
        self._log_nowait(f"✅ SELL исполнен @ {fill_price}")

        # Phase 4: place close BUY
        self._set_state(TaskState.CLOSING)

        close_price = calculate_close_price(fill_price, t.funding_rate, t.tick_size)
        self._log_nowait(
            f"Лимитка BUY (закрытие): {close_price} "
            f"(цель: -{t.funding_rate * 100:.2f}%)"
        )
        self._log_nowait(
            f"CLOSE_SUBMIT_START: side=BUY price={close_price} qty={t.quantity} since_t0_ms={self._elapsed_ms(self._t0_perf)}"
        )

        self._close_submit_perf = time.perf_counter()
        close_start_ts = time.perf_counter()
        buy_result = await self._exchange.place_limit_order(
            t.symbol, "BUY", close_price, t.quantity
        )
        close_rtt_ms = int((time.perf_counter() - close_start_ts) * 1000)
        self._bind_submitted_order("BUY", buy_result, close_price)
        self._log_nowait(
            f"CLOSE_SUBMIT_DONE: status={buy_result.status} "
            f"order_id={buy_result.order_id or '-'} source={getattr(buy_result, '_source', '-') } "
            f"rtt_ms={close_rtt_ms} since_t0_ms={self._elapsed_ms(self._t0_perf)} "
            f"configured_t0_ms={self._configured_t0_ms} local_ack_delta_ms={self._exchange_delta_ms(self._exchange_now_ms())}"
        )

        if buy_result.status == "ERROR":
            self._log_nowait("ОШИБКА лимитки BUY, закрытие по рынку", "ERROR")
            market_close_start = time.perf_counter()
            market_result = await self._exchange.market_close(t.symbol, "BUY", t.quantity)
            market_result = await self._resolve_market_close_fill(
                market_result,
                bind_price=fill_price,
            )
            self._log_nowait(
                f"MARKET_CLOSE_DONE: status={market_result.status} "
                f"order_id={market_result.order_id or '-'} source={getattr(market_result, '_source', '-') } "
                f"rtt_ms={int((time.perf_counter() - market_close_start) * 1000)} "
                f"filled_price={market_result.filled_price} filled_qty={market_result.filled_qty} "
                f"since_t0_ms={self._elapsed_ms(self._t0_perf)}"
            )
            await self._exchange.cancel_all_orders(t.symbol)
            await self._cleanup()

            if market_result.status == "ERROR":
                await self._log(
                    "ОШИБКА: Закрытие по рынку не выполнено, позиция может остаться открытой",
                    "ERROR",
                )
                return self._make_record(
                    "FAILED",
                    start_time,
                    entry=fill_price,
                    note="Market close failed",
                )

            m_price = market_result.filled_price or fill_price
            pnl = (fill_price - m_price) * t.quantity
            return self._make_record(
                "PARTIAL",
                start_time,
                entry=fill_price,
                close=m_price,
                pnl=pnl,
            )

        if buy_result.status == "FILLED":
            self._buy_result = buy_result
            self._buy_filled.set()

        confirmed_buy = await self._wait_for_fill_with_polling(self._buy_order_id, self._buy_filled, ORDER_TIMEOUT_SECONDS)

        if not self._buy_filled.is_set():
            if confirmed_buy and confirmed_buy.status == "FILLED":
                self._buy_result = confirmed_buy
                self._buy_filled.set()
                self._log_nowait("⚠️ BUY подтвержден ускоренным REST поллингом", "WARNING")
                close_filled_price = self._buy_result.filled_price or close_price
                pnl = (fill_price - close_filled_price) * t.quantity
                await self._exchange.cancel_all_orders(t.symbol)
                await self._cleanup()
                await self._log(
                    f"🎯 УСПЕХ: {fill_price} -> {close_filled_price} | PnL={pnl:+.4f} USDT"
                )
                return self._make_record(
                    "SUCCESS",
                    start_time,
                    entry=fill_price,
                    close=close_filled_price,
                    pnl=pnl,
                )

            close_qty = t.quantity
            if (
                confirmed_buy
                and confirmed_buy.status == "PARTIALLY_FILLED"
                and (confirmed_buy.filled_qty or 0) > 0
            ):
                filled_qty = min(float(confirmed_buy.filled_qty), float(t.quantity))
                close_qty = max(float(t.quantity) - filled_qty, 0.0)
                if close_qty <= 0:
                    close_filled_price = confirmed_buy.filled_price or close_price
                    pnl = (fill_price - close_filled_price) * t.quantity
                    await self._exchange.cancel_all_orders(t.symbol)
                    await self._cleanup()
                    return self._make_record(
                        "SUCCESS",
                        start_time,
                        entry=fill_price,
                        close=close_filled_price,
                        pnl=pnl,
                    )

                self._log_nowait(
                    f"⚠️ BUY частично исполнен ({filled_qty}), закрываем остаток по рынку ({close_qty})",
                    "WARNING",
                )

            self._log_nowait(
                f"CLOSE_LIMIT_TIMEOUT: wait_ms={ORDER_TIMEOUT_SECONDS * 1000:.0f} since_t0_ms={self._elapsed_ms(self._t0_perf)} remaining_qty={close_qty}",
                "WARNING",
            )
            market_close_start = time.perf_counter()
            market_result = await self._exchange.market_close(t.symbol, "BUY", close_qty)
            market_result = await self._resolve_market_close_fill(
                market_result,
                bind_price=close_price,
            )
            self._log_nowait(
                f"MARKET_CLOSE_DONE: status={market_result.status} "
                f"order_id={market_result.order_id or '-'} source={getattr(market_result, '_source', '-') } "
                f"rtt_ms={int((time.perf_counter() - market_close_start) * 1000)} "
                f"filled_price={market_result.filled_price} filled_qty={market_result.filled_qty} "
                f"since_t0_ms={self._elapsed_ms(self._t0_perf)}"
            )
            await self._exchange.cancel_all_orders(t.symbol)
            await self._cleanup()

            if market_result.status == "ERROR":
                await self._log(
                    "ОШИБКА: Закрытие по рынку не выполнено, позиция может остаться открытой",
                    "ERROR",
                )
                return self._make_record(
                    "FAILED",
                    start_time,
                    entry=fill_price,
                    note="Market close failed",
                )

            m_price = market_result.filled_price or close_price
            final_close = m_price
            final_pnl = (fill_price - m_price) * t.quantity
            if (
                confirmed_buy
                and confirmed_buy.status == "PARTIALLY_FILLED"
                and (confirmed_buy.filled_qty or 0) > 0
            ):
                filled_qty = min(float(confirmed_buy.filled_qty), float(t.quantity))
                remaining_qty = max(float(t.quantity) - filled_qty, 0.0)
                first_close = confirmed_buy.filled_price or close_price
                if remaining_qty > 0:
                    weighted_close = ((first_close * filled_qty) + (m_price * remaining_qty)) / float(t.quantity)
                else:
                    weighted_close = first_close
                final_close = weighted_close
                final_pnl = (fill_price - weighted_close) * t.quantity
            m_price = final_close
            if market_result.filled_price:
                pnl = final_pnl
                msg = f"⚠️ ЗАКРЫТО ПО РЫНКУ @ {m_price} | PnL={pnl:+.4f} USDT"
                level = "INFO" if pnl > 0 else "WARNING"
            else:
                m_price = 0.0
                pnl = 0.0
                msg = f"⚠️ ЗАКРЫТО ПО РЫНКУ: ЦЕНА НЕИЗВЕСТНА (сверка через 10с)"
                level = "WARNING"
                
            await self._log(msg, level)
            return self._make_record(
                "PARTIAL",
                start_time,
                entry=fill_price,
                close=m_price if m_price > 0 else None,
                pnl=pnl if m_price > 0 else None,
            )

        close_filled_price = self._buy_result.filled_price or close_price
        pnl = (fill_price - close_filled_price) * t.quantity

        await self._exchange.cancel_all_orders(t.symbol)
        await self._cleanup()

        await self._log(
            f"🎯 УСПЕХ: {fill_price} -> {close_filled_price} | PnL={pnl:+.4f} USDT"
        )
        return self._make_record(
            "SUCCESS",
            start_time,
            entry=fill_price,
            close=close_filled_price,
            pnl=pnl,
        )

    async def _cleanup(self):
        """Disconnect orderbook and user-data channels."""
        try:
            await self._exchange.disconnect_orderbook(self._task.symbol)
        except Exception:
            pass
        disconnect_market_trades = getattr(self._exchange, "disconnect_market_trades", None)
        if callable(disconnect_market_trades):
            try:
                await disconnect_market_trades(self._task.symbol)
            except Exception:
                pass
        try:
            await self._exchange.disconnect_user_data(self._on_user_data)
        except Exception:
            pass
        self._set_state(TaskState.DONE)

    def _make_record(
        self,
        status: str,
        start_time: float,
        entry: float = None,
        close: float = None,
        pnl: float = None,
        note: str = None,
    ) -> TradeRecord:
        """Create a TradeRecord from execution results."""
        duration_ms = int((time.time() - start_time) * 1000)
        record = TradeRecord(
            exchange=self._task.exchange,
            symbol=self._task.symbol,
            side="SELL",
            entry_price=entry,
            close_price=close,
            quantity=self._task.quantity,
            funding_rate=self._task.funding_rate,
            strategy=self._task.strategy.value,
            leverage=self._task.leverage,
            status=status,
            pnl=pnl,
            note=note,
            t0_time=self._task.t0_time.isoformat(),
            executed_at=self._exchange_now_dt().isoformat(),
            duration_ms=duration_ms,
        )
        self._trade_record = record
        return record
