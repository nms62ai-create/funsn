"""S strategy executor: SDK-driven adaptive long.

The strategy targets **negative-funding** events on any exchange the adapter
supports. At T0 the mark price drops; we wait for the SDK to detect seller
exhaustion (sellers are burning volume without making fresh lows) and open
a market long for the rebound. Exit is triggered by any of:

* hard position timeout -- ``sdk_max_holding_ms`` after T0,
* executor cancellation,
* (future work) an SDK exit signal from a guard-style channel.

Phase outline
-------------
1. **Pre-warm** -- from ``T0 - sdk_prewarm_seconds`` we start trade + depth
   streams through the AdaptiveBridge so the SDK (VPIN, exhaustion,
   realized-vol) warms up.
2. **Arm** -- at T0 we flip into a tight polling loop that calls
   ``bridge.consume_entry_signal(symbol, direction="SELL_EXHAUSTION",
   min_confidence=...)`` every ~5 ms.
3. **Enter** -- on the first matching signal we submit a market BUY
   (``place_market_order``) and remember the ``signal_id`` for the
   outcome loop.
4. **Manage** -- after a fill we hold until the hard timeout at
   ``T0 + sdk_max_holding_ms`` and then market-close (BUY -> SELL).
5. **Report** -- on close we forward ``bridge.report_outcome`` with
   ``pnl / fees / slippage / mfe / mae / holding_ms`` so the MAB can
   update the arm that selected the threshold.

The executor uses Bybit's and Binance's ``place_market_order`` /
``market_close`` helpers (both exchanges already expose them for the W
and spread strategies) so no new exchange-adapter plumbing is required.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Callable, Optional

from core.adaptive_bridge import AdaptiveBridge, BufferedSignal
from core.exchange_base import ExchangeAdapter
from storage.database import Database
from storage.models import (
    OrderBookDepthSnapshot,
    OrderBookSnapshot,
    OrderResult,
    TaskState,
    TradeRecord,
    TradeTask,
)

logger = logging.getLogger(__name__)


_VALID_SDK_MODES = {"primary", "log_only", "off"}


def _build_symbol_config(task: TradeTask):
    """Translate TradeTask SDK fields into an ``adaptive_sdk.SymbolConfig``.

    Import is deferred so tests that never touch the executor don't pay the
    ``adaptive-sdk`` import cost, and the executor can still be unit-tested
    with a fake bridge that never hits the SDK.
    """
    import sys
    from pathlib import Path

    sdk_root = Path(__file__).resolve().parents[2] / "adaptive-sdk"
    sdk_root_text = str(sdk_root)
    if sdk_root_text not in sys.path:
        sys.path.insert(0, sdk_root_text)
    from adaptive_sdk import SymbolConfig  # type: ignore

    v_aggr = float(getattr(task, "sdk_velocity_threshold_aggr", 0.5) or 0.5)
    v_norm = float(getattr(task, "sdk_velocity_threshold_norm", 1.0) or 1.0)
    v_cons = float(getattr(task, "sdk_velocity_threshold_cons", 1.5) or 1.5)
    return SymbolConfig(
        fixed_bucket_size=float(getattr(task, "sdk_fixed_bucket_size", 10.0) or 10.0),
        min_buckets_for_vpin=int(getattr(task, "sdk_min_buckets_for_vpin", 5) or 5),
        vpin_window=10,
        min_ticks_for_z=50,
        price_extrema_window_ms=int(getattr(task, "sdk_extrema_window_ms", 400) or 400),
        flow_window_ms=int(getattr(task, "sdk_flow_window_ms", 150) or 150),
        flow_lambda=float(getattr(task, "sdk_flow_lambda", 0.3) or 0.3),
        vpin_mid=float(getattr(task, "sdk_vpin_mid", 0.3) or 0.3),
        vpin_high=float(getattr(task, "sdk_vpin_high", 0.5) or 0.5),
        velocity_thresholds=(v_aggr, v_norm, v_cons),
        velocity_lambda=float(getattr(task, "sdk_velocity_lambda", 0.3) or 0.3),
        z_floor=float(getattr(task, "sdk_z_floor", 1.0) or 1.0),
        rv_scaling_enabled=bool(getattr(task, "sdk_rv_scaling_enabled", True)),
        rv_fast_lambda=float(getattr(task, "sdk_rv_fast_lambda", 0.05) or 0.05),
        rv_slow_lambda=float(getattr(task, "sdk_rv_slow_lambda", 0.004) or 0.004),
        extrema_guard_k=float(getattr(task, "sdk_extrema_guard_k", 2.0) or 2.0),
    )


def _compose_mab_reward(
    *,
    pnl: float,
    fees: float,
    slippage: float,
    mae_abs: float,
    holding_ms: float,
    max_holding_ms: float,
    notional: float,
) -> float:
    """Composite MAB reward per design.

    ``reward = net_pnl_pct - 0.5 * mae_pct - 0.1 * (holding_ms / max_holding_ms)``

    All PnL components are normalized by notional to be comparable across
    symbols with very different prices. A degenerate ``notional <= 0`` falls
    back to the raw net PnL for sanity.
    """
    net = pnl - fees - slippage
    if notional <= 0.0:
        net_pct = net
        mae_pct = mae_abs
    else:
        net_pct = net / notional
        mae_pct = mae_abs / notional
    denom = max_holding_ms if max_holding_ms > 0 else 1.0
    holding_penalty = 0.1 * (holding_ms / denom)
    return net_pct - 0.5 * mae_pct - holding_penalty


class SDKExecutor:
    """Executes a single SDK-driven long trade task end-to-end."""

    def __init__(
        self,
        task: TradeTask,
        exchange: ExchangeAdapter,
        db: Database,
        log_callback: Optional[Callable[[str, str], Any]] = None,
        status_callback: Optional[Callable[[str, dict], Any]] = None,
        adaptive_bridge: Optional[AdaptiveBridge] = None,
        now_ms: Optional[Callable[[], int]] = None,
    ):
        mode = str(getattr(task, "sdk_mode", "primary") or "primary").lower()
        if mode not in _VALID_SDK_MODES:
            raise ValueError(f"sdk_mode must be one of {_VALID_SDK_MODES}")
        self._task = task
        self._exchange = exchange
        self._db = db
        self._log_callback = log_callback
        self._status_callback = status_callback
        self._mode = mode
        self._now_ms = now_ms or (lambda: int(time.time() * 1000))
        self._cancelled = False
        self._entry_result: Optional[OrderResult] = None
        self._exit_result: Optional[OrderResult] = None
        self._entry_price: Optional[float] = None
        self._entry_fill_ms: Optional[int] = None
        self._latest_depth: Optional[OrderBookDepthSnapshot] = None
        self._latest_best_bid: Optional[float] = None
        self._latest_best_ask: Optional[float] = None
        self._mae_abs: float = 0.0
        self._mfe_abs: float = 0.0
        self._consumed_signal: Optional[BufferedSignal] = None
        self._trade_record: Optional[TradeRecord] = None
        self._exit_reason: str = ""
        # Bridge instance: allow injection (tests, shared setups) or build.
        self._adaptive: AdaptiveBridge = adaptive_bridge or AdaptiveBridge(
            mode="log_only" if mode == "log_only" else ("off" if mode == "off" else "log_only"),
        )
        # Per-task SymbolConfig: registered lazily when bridge is enabled.
        self._symbol_config = None
        try:
            if self._adaptive.enabled:
                self._symbol_config = _build_symbol_config(task)
                # Register the symbol in the SDK with our tuned config so warmup
                # uses funding-mode windows instead of SDK defaults.
                sdk = getattr(self._adaptive, "_sdk", None)
                if sdk is not None:
                    sym = str(task.symbol).upper()
                    sdk.register_symbol(sym, self._symbol_config)
                    self._adaptive._registered.add(sym)
        except Exception as exc:
            logger.exception("SDKExecutor failed to apply SymbolConfig: %s", exc)

    # ------------------------------------------------------------------
    # Properties & lifecycle
    # ------------------------------------------------------------------

    @property
    def task(self) -> TradeTask:
        return self._task

    @property
    def trade_record(self) -> Optional[TradeRecord]:
        return self._trade_record

    @property
    def mode(self) -> str:
        return self._mode

    def cancel(self) -> None:
        self._cancelled = True

    # ------------------------------------------------------------------
    # Public entry point
    # ------------------------------------------------------------------

    async def execute(self) -> TradeRecord:
        self._trade_record = self._new_record(status="FAILED")
        t0_ms = int(self._task.t0_time.timestamp() * 1000)
        prewarm_ms = t0_ms - int(float(getattr(self._task, "sdk_prewarm_seconds", 180.0) or 180.0) * 1000)

        try:
            await self._wait_until_ms(prewarm_ms)
            if self._cancelled:
                self._trade_record.status = "CANCELED"
                return self._trade_record

            self._set_state(TaskState.WARMUP)
            await self._start_streams()
            await self._log(
                "S_START "
                f"mode={self._mode} "
                f"prewarm_ms={prewarm_ms} t0_ms={t0_ms} "
                f"entry_window_ms={int(getattr(self._task, 'sdk_entry_window_ms', 5000) or 5000)} "
                f"max_holding_ms={int(getattr(self._task, 'sdk_max_holding_ms', 5000) or 5000)} "
                f"min_confidence={float(getattr(self._task, 'sdk_min_confidence', 0.3) or 0.3):.3f}"
            )

            # Wait for T0 before accepting signals. Signals emitted during
            # pre-warm are still buffered in the bridge, but the executor
            # only consumes them after T0 to avoid pre-funding false entries.
            await self._wait_until_ms(t0_ms)
            if self._cancelled:
                self._trade_record.status = "CANCELED"
                return self._trade_record

            await self._log_readiness(t0_ms)

            self._set_state(TaskState.ARMED)
            signal = await self._await_entry_signal(t0_ms)
            if signal is None:
                self._trade_record.status = "NO_TRADE"
                self._exit_reason = "no_signal"
                await self._log("S_NO_TRADE reason=no_signal", "INFO")
                return self._trade_record

            self._consumed_signal = signal
            # In observability modes we stop here -- no live trading.
            if self._mode != "primary":
                self._trade_record.status = "NO_TRADE"
                self._exit_reason = "log_only_signal_seen"
                await self._log(
                    f"S_LOG_ONLY signal_id={signal.signal_id} "
                    f"confidence={signal.confidence:.3f} vpin={signal.vpin:.3f}",
                    "INFO",
                )
                return self._trade_record

            entered = await self._enter_market(signal)
            if not entered:
                self._trade_record.status = "NO_TRADE"
                self._exit_reason = "entry_failed"
                await self._log("S_NO_TRADE reason=entry_failed", "WARNING")
                return self._trade_record

            self._set_state(TaskState.IN_POSITION)
            await self._manage_position(t0_ms)
            return self._trade_record
        except asyncio.CancelledError:
            await self._log("S_CANCELLED", "WARNING")
            if self._entry_result is not None:
                await self._close_position(reason="cancelled")
            if self._trade_record.status == "FAILED" and self._entry_result is None:
                self._trade_record.status = "CANCELED"
            raise
        except Exception as exc:
            logger.exception("SDK executor failed: %s", exc)
            if self._trade_record is not None:
                self._trade_record.status = "FAILED"
                self._trade_record.note = str(exc)
            return self._trade_record
        finally:
            await self._stop_streams()
            await self._report_outcome_if_any()
            self._set_state(TaskState.DONE)

    # ------------------------------------------------------------------
    # Streams
    # ------------------------------------------------------------------

    async def _start_streams(self) -> None:
        symbol = self._task.symbol
        # Orderbook (top-of-book) goes through the bridge for OBI + best_bid / ask.
        connect_depth = getattr(self._exchange, "connect_orderbook_depth", None)
        if callable(connect_depth):
            await connect_depth(symbol, self._on_depth, depth=50)
        else:
            await self._exchange.connect_orderbook(symbol, self._on_orderbook)
        connect_trades = getattr(self._exchange, "connect_market_trades", None)
        if callable(connect_trades):
            await connect_trades(symbol, self._on_trade)
        prepare = getattr(self._exchange, "prepare_trading_channel", None)
        if callable(prepare):
            try:
                await prepare(symbol)
            except Exception as exc:
                await self._log(f"S_PREPARE_CHANNEL warn={exc}", "WARNING")

    async def _stop_streams(self) -> None:
        symbol = self._task.symbol
        disconnect_depth = getattr(self._exchange, "disconnect_orderbook_depth", None)
        if callable(disconnect_depth):
            try:
                await disconnect_depth(symbol, depth=50)
            except Exception:
                pass
        else:
            try:
                await self._exchange.disconnect_orderbook(symbol)
            except Exception:
                pass
        disconnect_trades = getattr(self._exchange, "disconnect_market_trades", None)
        if callable(disconnect_trades):
            try:
                await disconnect_trades(symbol)
            except Exception:
                pass

    async def _on_trade(self, event: dict) -> None:
        if not self._adaptive.enabled:
            return
        # Bridge already returns the raw Signal; we rely on consume_entry_signal.
        try:
            self._adaptive.on_trade(event)
        except Exception as exc:
            logger.exception("SDK executor on_trade failed: %s", exc)
        # MAE / MFE tracking once we are in-position.
        if self._entry_price is None:
            return
        price = float(event.get("price") or 0.0)
        if price <= 0.0:
            return
        diff = price - self._entry_price
        if diff > 0.0 and diff > self._mfe_abs:
            self._mfe_abs = diff
        elif diff < 0.0 and -diff > self._mae_abs:
            self._mae_abs = -diff

    async def _on_depth(self, snapshot: OrderBookDepthSnapshot) -> None:
        self._latest_depth = snapshot
        try:
            self._latest_best_bid = float(snapshot.best_bid)
            self._latest_best_ask = float(snapshot.best_ask)
        except Exception:
            pass
        try:
            self._adaptive.on_book(snapshot)
        except Exception as exc:
            logger.exception("SDK executor on_depth failed: %s", exc)

    async def _on_orderbook(self, snapshot: OrderBookSnapshot) -> None:
        try:
            self._latest_best_bid = float(snapshot.best_bid)
            self._latest_best_ask = float(snapshot.best_ask)
        except Exception:
            pass

    # ------------------------------------------------------------------
    # Signal wait / entry
    # ------------------------------------------------------------------

    async def _await_entry_signal(self, t0_ms: int) -> Optional[BufferedSignal]:
        deadline = t0_ms + int(getattr(self._task, "sdk_entry_window_ms", 5000) or 5000)
        min_conf = float(getattr(self._task, "sdk_min_confidence", 0.3) or 0.3)
        while not self._cancelled and self._now_ms() <= deadline:
            signal = self._adaptive.consume_entry_signal(
                self._task.symbol,
                direction="SELL_EXHAUSTION",
                min_confidence=min_conf,
                drain_others=True,
            )
            if signal is not None:
                await self._log(
                    "S_SIGNAL "
                    f"signal_id={signal.signal_id} "
                    f"confidence={signal.confidence:.3f} "
                    f"vpin={signal.vpin:.3f} "
                    f"arm_id={signal.arm_id} "
                    f"t0_offset_ms={self._now_ms() - t0_ms}"
                )
                return signal
            await asyncio.sleep(0.005)
        return None

    async def _enter_market(self, signal: BufferedSignal) -> bool:
        self._set_state(TaskState.PENDING_ENTRY)
        place_market_order = getattr(self._exchange, "place_market_order", None)
        if not callable(place_market_order):
            await self._log("S_ENTRY_ABORT reason=exchange_missing_place_market_order", "ERROR")
            return False
        try:
            submit_start = time.perf_counter()
            result = await place_market_order(
                self._task.symbol,
                "BUY",
                self._task.quantity,
            )
            rtt_ms = int((time.perf_counter() - submit_start) * 1000)
        except Exception as exc:
            await self._log(f"S_ENTRY_ERROR {exc}", "ERROR")
            return False
        if result is None or str(getattr(result, "status", "")).upper() in {"ERROR", "REJECTED"}:
            await self._log(
                f"S_ENTRY_REJECTED status={getattr(result, 'status', '-')} rtt_ms={rtt_ms}",
                "WARNING",
            )
            return False

        self._entry_result = result
        self._entry_fill_ms = self._now_ms()
        if result.filled_price is not None:
            self._entry_price = float(result.filled_price)
        else:
            self._entry_price = (
                self._latest_best_ask
                if self._latest_best_ask and self._latest_best_ask > 0
                else None
            )
        self._trade_record.entry_price = self._entry_price
        self._trade_record.quantity = float(result.filled_qty or self._task.quantity)
        await self._log(
            "S_ENTRY_FILLED "
            f"price={self._entry_price} "
            f"qty={self._trade_record.quantity} "
            f"rtt_ms={rtt_ms} "
            f"order_id={getattr(result, 'order_id', '-') }"
        )
        return True

    # ------------------------------------------------------------------
    # Position management
    # ------------------------------------------------------------------

    async def _manage_position(self, t0_ms: int) -> None:
        hard_deadline = t0_ms + int(getattr(self._task, "sdk_max_holding_ms", 5000) or 5000)
        while not self._cancelled and self._now_ms() < hard_deadline:
            await asyncio.sleep(0.02)
        if self._cancelled:
            await self._close_position(reason="cancelled")
        else:
            await self._close_position(reason="timeout")

    async def _close_position(self, *, reason: str) -> None:
        if self._entry_result is None:
            return
        self._set_state(TaskState.PENDING_EXIT)
        self._exit_reason = reason
        await self._log(f"S_EXIT reason={reason}")
        qty = float(self._trade_record.quantity or self._task.quantity)
        try:
            exit_result = await self._exchange.market_close(
                self._task.symbol,
                "SELL",
                qty,
                suppress_reduceonly_reject_log=True,
            )
        except Exception as exc:
            await self._log(f"S_EXIT_ERROR {exc}", "ERROR")
            self._trade_record.status = "FAILED"
            return
        self._exit_result = exit_result
        close_price = float(getattr(exit_result, "filled_price", 0.0) or 0.0)
        if close_price <= 0.0 and self._latest_best_bid and self._latest_best_bid > 0:
            close_price = self._latest_best_bid
        if close_price > 0.0:
            self._trade_record.close_price = close_price
            if self._entry_price is not None:
                self._trade_record.pnl = (close_price - self._entry_price) * qty
        self._trade_record.status = "SUCCESS" if close_price > 0.0 else "PARTIAL"
        self._trade_record.note = f"exit={reason}"

    async def _report_outcome_if_any(self) -> None:
        if self._consumed_signal is None or not self._adaptive.enabled:
            return
        if self._entry_result is None or self._entry_price is None:
            # Signal observed but no trade actually happened (log_only / entry rejected).
            # Still report a zero-PnL outcome so the MAB sees we sampled that arm.
            self._adaptive.report_outcome(
                signal_id=self._consumed_signal.signal_id,
                symbol=self._task.symbol,
                pnl=0.0,
                fees=0.0,
                slippage=0.0,
                mfe=0.0,
                mae=0.0,
                holding_time_ms=0.0,
            )
            return
        holding_ms = 0.0
        if self._entry_fill_ms is not None:
            holding_ms = float(self._now_ms() - self._entry_fill_ms)
        qty = float(self._trade_record.quantity or self._task.quantity)
        notional = self._entry_price * qty if self._entry_price else 0.0
        pnl = float(self._trade_record.pnl or 0.0)
        fees = float(self._trade_record.fee or 0.0)
        # Slippage proxy = intended_mid - actual_entry (positive means worse entry).
        slippage = 0.0
        # MAB reward is composed client-side; the SDK already applies
        # ``pnl - fees - slippage`` by default, so we pre-compose the full
        # reward into ``pnl`` and zero out the others for deterministic math.
        reward = _compose_mab_reward(
            pnl=pnl,
            fees=fees,
            slippage=slippage,
            mae_abs=self._mae_abs * qty,
            holding_ms=holding_ms,
            max_holding_ms=float(getattr(self._task, "sdk_max_holding_ms", 5000) or 5000),
            notional=notional,
        )
        self._adaptive.report_outcome(
            signal_id=self._consumed_signal.signal_id,
            symbol=self._task.symbol,
            pnl=reward,
            fees=0.0,
            slippage=0.0,
            mfe=self._mfe_abs * qty,
            mae=self._mae_abs * qty,
            holding_time_ms=holding_ms,
        )

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    async def _wait_until_ms(self, target_ms: int) -> None:
        while not self._cancelled:
            delta = target_ms - self._now_ms()
            if delta <= 0:
                return
            await asyncio.sleep(min(delta / 1000.0, 0.25))

    async def _log_readiness(self, t0_ms: int) -> None:
        state = self._adaptive.state(self._task.symbol) if self._adaptive.enabled else {}
        await self._log(
            "S_READY "
            f"t0_offset_ms={self._now_ms() - t0_ms} "
            f"is_ready={state.get('is_ready')} "
            f"buckets_filled={state.get('buckets_filled')} "
            f"vpin={state.get('vpin')} "
            f"rv_regime={state.get('rv_regime')}"
        )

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
            try:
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
            except RuntimeError:
                # Status callback called outside an event loop -- ignore in tests.
                pass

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
