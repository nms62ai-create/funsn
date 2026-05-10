"""Bybit W strategy executor: post-funding lower-wall long."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Callable, Optional

from core.adaptive_bridge import AdaptiveBridge
from core.exchange_base import ExchangeAdapter
from core.wall_strategy import BybitWallDetector, WallPosition, WallStrategyConfig
from storage.database import Database
from storage.models import OrderBookDepthSnapshot, OrderResult, TaskState, TradeRecord, TradeTask

logger = logging.getLogger(__name__)


class BybitWallExecutor:
    """Executes the Bybit-only lower-wall long strategy."""

    def __init__(
        self,
        task: TradeTask,
        exchange: ExchangeAdapter,
        db: Database,
        log_callback: Optional[Callable[[str, str], Any]] = None,
        status_callback: Optional[Callable[[str, dict], Any]] = None,
        adaptive_bridge: Optional[AdaptiveBridge] = None,
    ):
        self._task = task
        self._exchange = exchange
        self._db = db
        self._log_callback = log_callback
        self._status_callback = status_callback
        self._cancelled = False
        self._done = asyncio.Event()
        self._entry_submitted = False
        self._entry_filled = False
        self._entry_status_unknown = False
        self._entry_lock = asyncio.Lock()
        self._closing = False
        self._latest_depth: Optional[OrderBookDepthSnapshot] = None
        self._entry_order: Optional[OrderResult] = None
        self._exit_order: Optional[OrderResult] = None
        self._take_profit_order: Optional[OrderResult] = None
        self._entry_price: Optional[float] = None
        self._position: Optional[WallPosition] = None
        self._exit_reason: str = ""
        self._trade_record: Optional[TradeRecord] = None
        self._last_entry_reject_reason: str = "not_checked"
        self._last_entry_reject_log_ms: int = 0
        self._last_entry_signal_snapshot: dict[str, Any] = {}
        self._baseline_logged = False
        self._trading_channel_ready = False
        self.detector = BybitWallDetector(WallStrategyConfig(
            baseline_band_pct=float(getattr(task, "wall_baseline_band_pct", 1.0) or 1.0),
            min_bid_multiplier=float(getattr(task, "wall_min_bid_multiplier", 2.5) or 2.5),
            max_depth_age_ms=250,
        ))
        self._adaptive = adaptive_bridge or AdaptiveBridge(
            mode=str(getattr(task, "wall_sdk_mode", "log_only") or "log_only")
        )

    @property
    def stream_start_ms(self) -> int:
        lead_ms = int(float(getattr(self._task, "wall_baseline_seconds", 20.0) or 20.0) * 1000)
        return int(self._task.t0_time.timestamp() * 1000) - lead_ms

    @property
    def in_position(self) -> bool:
        return self._position is not None and not self._closing

    @property
    def trade_record(self) -> Optional[TradeRecord]:
        return self._trade_record

    def cancel(self):
        self._cancelled = True
        self._done.set()

    async def execute(self) -> TradeRecord:
        self._trade_record = self._new_record(status="FAILED")
        try:
            await self._wait_until_ms(self.stream_start_ms)
            if self._cancelled:
                self._trade_record.status = "CANCELED"
                return self._trade_record

            self._set_state(TaskState.WARMUP)
            await self._start_streams()
            await self._log(
                "W_START "
                f"stream_start_ms={self.stream_start_ms} "
                f"t0_ms={self._t0_ms} "
                f"entry_window_ms={int(getattr(self._task, 'wall_entry_window_ms', 250) or 250)} "
                f"baseline_s={float(getattr(self._task, 'wall_baseline_seconds', 20.0) or 20.0)} "
                f"min_bid_x={float(getattr(self._task, 'wall_min_bid_multiplier', 2.5) or 2.5)} "
                f"sdk={getattr(self._task, 'wall_sdk_mode', 'log_only')}"
            )
            self._set_state(TaskState.ARMED)

            entry_deadline_ms = self._t0_ms + int(getattr(self._task, "wall_entry_window_ms", 250) or 250)
            while not self._cancelled and not self._position and self._now_ms() <= entry_deadline_ms:
                if self._latest_depth is not None:
                    await self._try_entry(self._latest_depth)
                await asyncio.sleep(0.005)

            if self._cancelled:
                self._trade_record.status = "CANCELED"
                return self._trade_record
            if self._position is None:
                if self._has_entry_fill():
                    return self._trade_record
                if self._entry_status_unknown:
                    return self._trade_record
                self._trade_record.status = "NO_TRADE"
                self._exit_reason = "entry_window_expired"
                await self._log_no_trade("entry_window_expired")
                return self._trade_record

            self._set_state(TaskState.MANAGING)
            timeout_ms = self._t0_ms + int(float(getattr(self._task, "wall_position_timeout_seconds", 15.0) or 15.0) * 1000)
            while not self._cancelled and self._position is not None and self._now_ms() <= timeout_ms:
                if self._latest_depth is not None:
                    await self._try_exit(self._latest_depth)
                await asyncio.sleep(0.01)

            if self._position is not None and not self._cancelled:
                await self._close_position("position_timeout")
            if self._cancelled and self._position is not None:
                await self._close_position("cancelled")
            if self._trade_record.status == "FAILED":
                if self._exit_order:
                    self._trade_record.status = "SUCCESS"
                elif not self._has_entry_fill() and not self._entry_status_unknown:
                    self._trade_record.status = "NO_TRADE"
            return self._trade_record
        except Exception as exc:
            logger.exception("Bybit W executor failed: %s", exc)
            if self._trade_record:
                self._trade_record.status = "FAILED"
            return self._trade_record or self._new_record(status="FAILED")
        finally:
            await self._stop_streams()
            self._set_state(TaskState.DONE)

    async def on_depth(self, snapshot: OrderBookDepthSnapshot) -> None:
        self._latest_depth = snapshot
        self._adaptive.on_book(snapshot)

        now_ms = self._now_ms()
        if now_ms < self._t0_ms:
            self.detector.add_baseline_snapshot(snapshot)
            return

        await self._log_baseline_once()
        if self._position is None:
            await self._try_entry(snapshot)
        else:
            await self._try_exit(snapshot)

    async def on_trade(self, event: dict) -> None:
        self._adaptive.on_trade(event)

    async def _try_entry(self, snapshot: OrderBookDepthSnapshot) -> None:
        if self._entry_submitted or self._position is not None or self._cancelled or self._entry_status_unknown:
            return
        async with self._entry_lock:
            await self._try_entry_locked(snapshot)

    async def _try_entry_locked(self, snapshot: OrderBookDepthSnapshot) -> None:
        if self._entry_submitted or self._position is not None or self._cancelled or self._entry_status_unknown:
            return
        now_ms = self._now_ms()
        if now_ms < self._t0_ms:
            return
        entry_deadline_ms = self._t0_ms + int(getattr(self._task, "wall_entry_window_ms", 250) or 250)
        if now_ms > entry_deadline_ms:
            return

        await self._log_baseline_once()
        if self.detector.baseline.average_bid_level_size <= 0:
            self.detector.add_baseline_snapshot(snapshot)
            await self._log_entry_reject(
                "no_baseline",
                now_ms=now_ms,
                snapshot=snapshot,
                signal_snapshot={},
            )
            return

        entry_price = self._marketable_buy_price(snapshot)
        signal = self.detector.detect_entry(
            snapshot,
            now_ms=now_ms,
            entry_price=entry_price,
            funding_rate=float(self._task.funding_rate),
            tick_size=float(self._task.tick_size or 0.01),
        )
        signal_snapshot = {
            "wall": signal.lower_wall_price,
            "size": signal.lower_wall_size,
            "mult": signal.multiplier,
            "stop": signal.stop_price,
            "distance_pct": self._distance_to_wall_pct(snapshot, signal.lower_wall_price),
            "entry_price": entry_price,
            "required_stop_pct": self._required_stop_pct(entry_price, signal.lower_wall_price),
            "allowed_stop_pct": float(self._task.funding_rate) * 100.0,
        }
        self._last_entry_reject_reason = signal.reason
        self._last_entry_signal_snapshot = signal_snapshot
        if not signal.should_enter:
            await self._log_entry_reject(
                signal.reason,
                now_ms=now_ms,
                snapshot=snapshot,
                signal_snapshot=signal_snapshot,
            )
            return

        self._entry_submitted = True
        self._set_state(TaskState.PENDING_ENTRY)
        await self._log(
            "W_ENTRY signal "
            f"wall={signal.lower_wall_price} size={signal.lower_wall_size} "
            f"mult={signal.multiplier:.2f} limit={entry_price} stop={signal.stop_price}"
        )
        submit_now_ms = self._now_ms()
        submit_timeout_s = max((entry_deadline_ms - submit_now_ms) / 1000.0, 0.001)
        try:
            order = await asyncio.wait_for(
                self._exchange.place_ioc_limit_order(
                    self._task.symbol,
                    "BUY",
                    entry_price,
                    self._task.quantity,
                ),
                timeout=submit_timeout_s,
            )
        except asyncio.TimeoutError:
            self._entry_status_unknown = True
            if self._trade_record is None:
                self._trade_record = self._new_record(status="FAILED")
            self._trade_record.status = "FAILED"
            self._trade_record.note = "W entry submit timeout: order status unknown; safety flatten requested"
            await self._log(
                "W_ENTRY_TIMEOUT "
                f"phase=submit timeout_ms={int(submit_timeout_s * 1000)} "
                f"t0_offset_ms={self._now_ms() - self._t0_ms} "
                "action=safety_flatten",
                "WARNING",
            )
            await self._safety_flatten("entry_submit_timeout")
            return
        fill = await self._resolve_fill(order)
        if not fill or fill.status not in {"FILLED", "PARTIALLY_FILLED"}:
            if self._entry_status_unknown:
                return
            self._entry_submitted = False
            await self._log("W_ENTRY no fill", "INFO")
            return

        self._entry_order = fill
        self._entry_filled = True
        self._entry_price = float(fill.filled_price or entry_price)
        filled_qty = float(fill.filled_qty or self._task.quantity)
        self._position = WallPosition(
            lower_wall_price=float(signal.lower_wall_price or 0.0),
            baseline_size=self.detector.baseline.average_bid_level_size,
            entry_price=self._entry_price,
            stop_price=float(signal.stop_price or 0.0),
        )
        self._trade_record = self._new_record(status="FAILED")
        self._trade_record.entry_price = self._entry_price
        self._trade_record.quantity = filled_qty
        self._set_state(TaskState.IN_POSITION)
        await self._place_take_profit(snapshot, filled_qty)

    async def _try_exit(self, snapshot: OrderBookDepthSnapshot) -> None:
        if self._position is None or self._closing:
            return
        guard_reason = self._adaptive.exit_guard(self._task.symbol, context={
            "entry_price": self._entry_price,
            "best_bid": snapshot.best_bid,
            "best_ask": snapshot.best_ask,
        })
        exit_signal = self.detector.detect_exit(
            snapshot,
            position=self._position,
            flow_danger_reason=guard_reason,
        )
        if exit_signal.should_exit:
            await self._close_position(exit_signal.reason)

    async def _close_position(self, reason: str) -> None:
        if self._position is None or self._closing:
            return
        self._closing = True
        self._exit_reason = reason
        self._set_state(TaskState.PENDING_EXIT)
        await self._log(f"W_EXIT reason={reason}")
        cancel_all = getattr(self._exchange, "cancel_all_orders", None)
        if callable(cancel_all):
            try:
                await cancel_all(self._task.symbol)
            except Exception as exc:
                await self._log(f"W_CANCEL_ORDERS failed reason={reason} error={exc}", "WARNING")
        self._exit_order = await self._exchange.market_close(
            self._task.symbol,
            "SELL",
            self._task.quantity,
        )
        if self._trade_record is None:
            self._trade_record = self._new_record(status="FAILED")
        if self._exit_order and self._exit_order.filled_price is not None:
            self._trade_record.close_price = float(self._exit_order.filled_price)
        self._trade_record.status = "SUCCESS" if self._exit_order and self._exit_order.status != "ERROR" else "FAILED"
        self._position = None
        self._closing = False
        self._done.set()

    async def _resolve_fill(self, order: OrderResult) -> Optional[OrderResult]:
        if order.status in {"FILLED", "PARTIALLY_FILLED"}:
            return order
        get_order_status = getattr(self._exchange, "get_order_status", None)
        if not callable(get_order_status) or not order.order_id:
            return None
        deadline = time.perf_counter() + 0.35
        while time.perf_counter() <= deadline:
            remaining_s = deadline - time.perf_counter()
            if remaining_s <= 0:
                break
            try:
                fill = await asyncio.wait_for(
                    get_order_status(self._task.symbol, order.order_id),
                    timeout=min(0.12, remaining_s),
                )
            except asyncio.TimeoutError:
                break
            if fill and fill.status in {"FILLED", "PARTIALLY_FILLED", "CANCELED", "REJECTED", "ERROR"}:
                return fill
            await asyncio.sleep(0.02)
        self._entry_status_unknown = True
        if self._trade_record is None:
            self._trade_record = self._new_record(status="FAILED")
        self._trade_record.status = "FAILED"
        self._trade_record.note = "W entry status timeout: order status unknown; safety flatten requested"
        await self._log(
            "W_ENTRY_STATUS_TIMEOUT "
            f"order_id={order.order_id} "
            f"t0_offset_ms={self._now_ms() - self._t0_ms} "
            "action=safety_flatten",
            "WARNING",
        )
        await self._safety_flatten("entry_status_timeout")
        return None

    def _has_entry_fill(self) -> bool:
        return self._entry_filled or self._entry_order is not None

    async def _place_take_profit(self, snapshot: OrderBookDepthSnapshot, quantity: float) -> None:
        if quantity <= 0 or self._entry_price is None:
            return
        signal = self.detector.detect_take_profit(
            snapshot,
            now_ms=self._now_ms(),
            entry_price=self._entry_price,
            tick_size=float(self._task.tick_size or 0.01),
        )
        if not signal.should_place:
            await self._log(
                "W_TP_SKIP "
                f"reason={signal.reason} "
                f"upper_wall={signal.upper_wall_price} "
                f"size={signal.upper_wall_size:.8g} "
                f"mult={signal.multiplier:.2f} "
                f"tp={signal.take_profit_price}",
                "INFO",
            )
            return
        try:
            self._take_profit_order = await self._exchange.place_limit_order(
                self._task.symbol,
                "SELL",
                float(signal.take_profit_price),
                quantity,
                time_in_force="GTC",
                reduce_only=True,
            )
            await self._log(
                "W_TP_PLACE "
                f"upper_wall={signal.upper_wall_price} "
                f"size={signal.upper_wall_size:.8g} "
                f"mult={signal.multiplier:.2f} "
                f"price={signal.take_profit_price} "
                f"order_id={self._take_profit_order.order_id} "
                f"status={self._take_profit_order.status}",
                "INFO",
            )
        except Exception as exc:
            await self._log(f"W_TP_PLACE failed error={exc}", "WARNING")

    async def _safety_flatten(self, reason: str) -> None:
        flatten = getattr(self._exchange, "emergency_flatten", None)
        if not callable(flatten):
            await self._log(f"W_SAFETY_FLATTEN skipped reason={reason} no_exchange_method", "ERROR")
            return
        self._set_state(TaskState.PENDING_EXIT)
        try:
            result = await flatten({self._task.symbol: self._task.quantity})
            await self._log(
                "W_SAFETY_FLATTEN "
                f"reason={reason} "
                f"cancelled_symbols={result.get('cancelled_symbols')} "
                f"closed_positions={result.get('closed_positions')} "
                f"errors={result.get('errors')}",
                "WARNING",
            )
        except Exception as exc:
            await self._log(f"W_SAFETY_FLATTEN failed reason={reason} error={exc}", "ERROR")

    async def _start_streams(self) -> None:
        await self._exchange.connect_orderbook_depth(
            self._task.symbol,
            self.on_depth,
            depth=50,
        )
        connect_trades = getattr(self._exchange, "connect_market_trades", None)
        if callable(connect_trades):
            await connect_trades(self._task.symbol, self.on_trade)
        prepare_channel = getattr(self._exchange, "prepare_trading_channel", None)
        if callable(prepare_channel):
            timeout_s = max((self._t0_ms - self._now_ms()) / 1000.0 - 0.25, 1.0)
            try:
                await asyncio.wait_for(prepare_channel(self._task.symbol), timeout=timeout_s)
                self._trading_channel_ready = True
                await self._log("W_CHANNEL_READY trade_ws=ready")
            except asyncio.TimeoutError:
                self._trading_channel_ready = False
                await self._log(
                    f"W_CHANNEL_WARN trade_ws=timeout timeout_s={timeout_s:.3f}",
                    "WARNING",
                )
            except Exception as exc:
                self._trading_channel_ready = False
                await self._log(f"W_CHANNEL_WARN trade_ws=error error={exc}", "WARNING")
        else:
            self._trading_channel_ready = True

    async def _log_baseline_once(self) -> None:
        if self._baseline_logged:
            return
        self._baseline_logged = True
        baseline = self.detector.baseline
        await self._log(
            "W_BASELINE "
            f"samples={baseline.sample_count} "
            f"levels={baseline.level_count} "
            f"avg_bid_level={baseline.average_bid_level_size:.8g}"
        )

    async def _log_entry_reject(
        self,
        reason: str,
        *,
        now_ms: int,
        snapshot: OrderBookDepthSnapshot,
        signal_snapshot: dict[str, Any],
    ) -> None:
        if now_ms - self._last_entry_reject_log_ms < 40 and reason == self._last_entry_reject_reason:
            return
        self._last_entry_reject_log_ms = now_ms
        self._last_entry_reject_reason = reason
        baseline_avg = self.detector.baseline.average_bid_level_size
        depth_age_ms = now_ms - int(snapshot.timestamp or now_ms)
        await self._log(
            "W_ENTRY_REJECT "
            f"reason={reason} "
            f"t0_offset_ms={now_ms - self._t0_ms} "
            f"baseline_avg={baseline_avg:.8g} "
            f"best_bid={snapshot.best_bid:.10g} "
            f"best_ask={snapshot.best_ask:.10g} "
            f"depth_age_ms={depth_age_ms} "
            f"wall={signal_snapshot.get('wall')} "
            f"size={float(signal_snapshot.get('size') or 0.0):.8g} "
            f"mult={float(signal_snapshot.get('mult') or 0.0):.2f} "
            f"distance_pct={signal_snapshot.get('distance_pct')} "
            f"entry_price={signal_snapshot.get('entry_price')} "
            f"required_stop_pct={signal_snapshot.get('required_stop_pct')} "
            f"allowed_stop_pct={signal_snapshot.get('allowed_stop_pct')} "
            f"stop={signal_snapshot.get('stop')}",
            "INFO",
        )

    async def _log_no_trade(self, reason: str) -> None:
        latest = self._latest_depth
        baseline = self.detector.baseline
        now_ms = self._now_ms()
        if latest is None:
            depth_text = "last_depth=none"
        else:
            depth_text = (
                f"best_bid={latest.best_bid:.10g} "
                f"best_ask={latest.best_ask:.10g} "
                f"last_depth_age_ms={now_ms - int(latest.timestamp or now_ms)}"
            )
        await self._log(
            "W_NO_TRADE "
            f"reason={reason} "
            f"last_reject={self._last_entry_reject_reason} "
            f"baseline_samples={baseline.sample_count} "
            f"baseline_levels={baseline.level_count} "
            f"baseline_avg={baseline.average_bid_level_size:.8g} "
            f"{depth_text} "
            f"last_signal={self._last_entry_signal_snapshot}",
            "INFO",
        )

    async def _stop_streams(self) -> None:
        disconnect_depth = getattr(self._exchange, "disconnect_orderbook_depth", None)
        if callable(disconnect_depth):
            await disconnect_depth(self._task.symbol, depth=50)
        disconnect_trades = getattr(self._exchange, "disconnect_market_trades", None)
        if callable(disconnect_trades):
            await disconnect_trades(self._task.symbol)

    def _marketable_buy_price(self, snapshot: OrderBookDepthSnapshot) -> float:
        offset_pct = float(getattr(self._task, "wall_ioc_offset_pct", 0.03) or 0.03)
        raw_price = snapshot.best_ask * (1.0 + offset_pct / 100.0)
        tick = float(self._task.tick_size or 0.01)
        if tick <= 0:
            return round(raw_price, 10)
        ticks = int(raw_price / tick + 0.999999)
        return round(ticks * tick, 10)

    @staticmethod
    def _distance_to_wall_pct(
        snapshot: OrderBookDepthSnapshot,
        wall_price: Optional[float],
    ) -> Optional[float]:
        if not wall_price or wall_price <= 0 or snapshot.best_ask <= 0:
            return None
        return ((snapshot.best_ask - float(wall_price)) / float(wall_price)) * 100.0

    @staticmethod
    def _required_stop_pct(
        entry_price: float,
        wall_price: Optional[float],
    ) -> Optional[float]:
        if not wall_price or wall_price <= 0 or entry_price <= 0:
            return None
        return ((entry_price - float(wall_price)) / entry_price) * 100.0

    @property
    def _t0_ms(self) -> int:
        return int(self._task.t0_time.timestamp() * 1000)

    def _now_ms(self) -> int:
        return int(time.time() * 1000)

    async def _wait_until_ms(self, target_ms: int) -> None:
        while not self._cancelled:
            delta_ms = target_ms - self._now_ms()
            if delta_ms <= 0:
                return
            await asyncio.sleep(min(delta_ms / 1000.0, 0.25))

    async def _log(self, message: str, level: str = "INFO") -> None:
        ts = datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]
        full_msg = f"[{ts}] [{self._task.id[:8]}] [{self._task.instrument_label}] {message}"
        logger.info(full_msg)
        if self._log_callback:
            try:
                await self._log_callback(full_msg, level)
            except Exception:
                pass

    def _set_state(self, state: TaskState) -> None:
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

    def _new_record(self, status: str) -> TradeRecord:
        return TradeRecord(
            exchange=self._task.exchange,
            symbol=self._task.symbol,
            side="BUY",
            quantity=self._task.quantity,
            funding_rate=self._task.funding_rate,
            strategy=self._task.strategy.value,
            leverage=self._task.leverage,
            status=status,
            t0_time=self._task.t0_time.isoformat(),
        )
