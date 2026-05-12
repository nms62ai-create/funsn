"""Liquidity Catch Executor - handles the L strategy (ladder placement, blackout, and management)."""

import asyncio
import logging
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Callable, Optional

from core.exchange_base import ExchangeAdapter
from core.lc_analyzer import FundingEventAnalyzer
from core.lc_heatmap import HeatmapAnalyzer, LocalOrderbook
from executor.lc_state import LadderOrderState, ShadowPosition
from storage.database import Database
from storage.models import TaskState, TradeRecord, TradeTask

logger = logging.getLogger(__name__)


class LiquidityCatchExecutor:
    """Executes the Liquidity Catch (Strategy L) task lifecycle."""

    def __init__(
        self,
        task: TradeTask,
        exchange: ExchangeAdapter,
        db: Database,
        log_callback: Optional[Callable[[str, str], Any]] = None,
        status_callback: Optional[Callable[[str, dict], Any]] = None,
    ):
        self._task = task
        self._exchange = exchange
        self._db = db
        self._log_callback = log_callback
        self._status_callback = status_callback

        self._trade_record: Optional[TradeRecord] = None
        self._cancelled = False

        self._analyzer: Optional[FundingEventAnalyzer] = None
        self._analysis_result: dict = {}

        self._clock_offset_ms: int = 0

        self._shadow = ShadowPosition()
        self._shadow_position_qty = 0.0
        self._shadow_entry_value = 0.0
        self._ladder_orders: list[LadderOrderState] = []
        self._last_tape_price: Optional[float] = None
        self._market_trade_feed_active = False
        self._depth_feed_active = False
        self._local_orderbook: Optional[LocalOrderbook] = None
        self._pending_depth_events: deque[dict] = deque(maxlen=256)
        self._depth_bootstrap_task: Optional[asyncio.Task] = None
        self._depth_resync_task: Optional[asyncio.Task] = None
        self._depth_resync_backoff_until_ms: int = 0
        self._heatmap = HeatmapAnalyzer()
        self._heatmap_best_zone: Optional[dict] = None
        self._qualification_decision: str = "unknown"
        self._blackout_emergency_close_sent = False
        self._planned_flush_zone: Optional[dict] = None
        self._last_warmup_retry_ms: int = 0
        self._clock_sync_task: Optional[asyncio.Task] = None
        self._prepare_channel_task: Optional[asyncio.Task] = None
        self._market_trade_connect_task: Optional[asyncio.Task] = None
        self._depth_feed_connect_task: Optional[asyncio.Task] = None

    def cancel(self):
        self._cancelled = True

    async def execute(self) -> TradeRecord:
        """Main entry point for LC execution."""
        from storage.models import TradeStatus

        self._trade_record = TradeRecord(
            exchange=self._task.exchange,
            symbol=self._task.symbol,
            side="BUY",
            quantity=self._task.quantity,
            funding_rate=self._task.funding_rate,
            strategy=self._task.strategy.value,
            leverage=self._task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=self._task.t0_time.isoformat(),
        )

        try:
            self._analyzer = FundingEventAnalyzer(self._db)

            await self._run_phase_1_analysis()
            if self._cancelled:
                return self._finalize()

            await self._run_phase_2_warmup()
            if self._cancelled or self._task.state == TaskState.DONE:
                return self._finalize()

            should_trade = await self._run_phase_qualification()
            if self._cancelled or not should_trade:
                return self._finalize()

            await self._run_phase_3_ladder_placement()
            if self._cancelled:
                return self._finalize()

            await self._run_phase_4_blackout()
            if self._cancelled:
                return self._finalize()

            await self._run_phase_5_reconciliation()
            if self._cancelled:
                return self._finalize()

            await self._run_phase_6_management()
            if self._cancelled:
                return self._finalize()

            await self._run_phase_7_post_trade_cleanup()
            if self._cancelled:
                return self._finalize()

        except Exception as e:
            logger.exception("LC Task failed", exc_info=True)
            self._log_nowait(f"Task Failed: {str(e)}", "ERROR")
            self._trade_record.status = TradeStatus.FAILED.value
        finally:
            await self._cancel_background_warmup_tasks()
            await self._cancel_depth_bootstrap_task()
            await self._cancel_depth_resync_task()
            await self._stop_depth_feed()
            await self._stop_market_trade_feed()
            if self._analyzer:
                await self._analyzer.close()

        return self._finalize()

    async def _run_phase_1_analysis(self):
        """Monitor & Analysis phase. Analyze past funding and build heatmap context."""
        self._set_state(TaskState.ANALYZING)
        self._log_nowait("Phase 1: Starting Analysis...")

        self._analysis_result = await self._analyzer.analyze_past_events(
            self._task.symbol,
            self._effective_funding_rate(),
            self._task.t0_time,
        )
        analysis = self._analysis_result or {}
        funding_rate_abs = self._effective_funding_rate()
        drop_multiple = float(analysis.get("median_drop_multiple", 0.0) or 0.0)
        expected_drop_pct = funding_rate_abs * drop_multiple * 100.0
        self._log_nowait(
            "Analysis Complete: "
            f"confidence={analysis.get('confidence', 'none')} | "
            f"source={analysis.get('history_source', 'unknown')} | "
            f"symbol_events={int(analysis.get('same_symbol_event_count', analysis.get('event_count', 0)) or 0)} | "
            f"selected_events={int(analysis.get('selected_event_count', analysis.get('event_count', 0)) or 0)} | "
            f"total_valid_events={int(analysis.get('total_valid_event_count', analysis.get('events_analyzed', 0)) or 0)} | "
            f"funding={funding_rate_abs * 100.0:.3f}% | "
            f"drop_multiple={drop_multiple:.4f}x | "
            f"expected_drop={expected_drop_pct:.3f}%"
        )

        t0_ms = int(self._task.t0_time.timestamp() * 1000)
        prewarm_lead_ms = int(self._prewarm_lead_seconds() * 1000)
        while True:
            if self._cancelled:
                return
            now_ms = self._exchange_now_ms()
            if t0_ms - now_ms <= prewarm_lead_ms:
                break
            await asyncio.sleep(0.5)

    async def _run_phase_2_warmup(self):
        """Warmup Phase: Prepare connections and sync state before placement."""
        from storage.models import TradeStatus

        self._set_state(TaskState.WARMUP)
        self._log_nowait("Phase 2: Warmup (syncing clock & streams)")

        prepare_channel = getattr(self._exchange, "prepare_trading_channel", None)
        self._launch_background_warmup_task("_clock_sync_task", self._sync_exchange_clock, "clock sync")
        if callable(prepare_channel):
            self._launch_background_warmup_task(
                "_prepare_channel_task",
                lambda: prepare_channel(self._task.symbol),
                "trading channel prewarm",
            )
        self._launch_background_warmup_task(
            "_market_trade_connect_task",
            self._start_market_trade_feed,
            "market trade warmup",
        )
        self._launch_background_warmup_task(
            "_depth_feed_connect_task",
            self._start_depth_feed,
            "depth warmup",
        )

        t0_ms = int(self._task.t0_time.timestamp() * 1000)
        placement_offset_ms = int(getattr(self._task, "lc_placement_offset_ms", 100) or 0)
        placement_offset_ms = max(0, placement_offset_ms)
        target_placement_ms = t0_ms - placement_offset_ms

        ready = await self._wait_for_execution_readiness(target_placement_ms)
        if not ready:
            diagnostics = self._execution_channel_diagnostics()
            diagnostics_text = self._format_execution_channel_diagnostics(diagnostics)
            self._log_nowait(
                "Warmup deadline missed: channels were not ready before placement time. "
                f"Skipping trade. readiness={diagnostics_text}",
                "WARNING",
            )
            if self._trade_record:
                self._trade_record.status = TradeStatus.NO_TRADE.value
                self._trade_record.note = f"Connectivity gate: {diagnostics_text}"
            self._qualification_decision = "skip"
            self._set_state(TaskState.DONE)
            return

        while True:
            if self._cancelled:
                return
            now_ms = self._exchange_now_ms()
            if now_ms >= target_placement_ms:
                break
            rem = (target_placement_ms - now_ms) / 1000.0
            if rem > 0.05:
                await asyncio.sleep(rem * 0.5)
            else:
                await asyncio.sleep(0.001)

    async def _wait_for_execution_readiness(self, deadline_ms: int) -> bool:
        await self._retry_missing_warmup_channels()
        await asyncio.sleep(0)
        while True:
            if self._cancelled:
                return False
            if self._execution_channels_ready():
                return True
            now_ms = self._exchange_now_ms()
            if now_ms >= deadline_ms:
                return False
            if now_ms - self._last_warmup_retry_ms >= 2000:
                await self._retry_missing_warmup_channels()
                await asyncio.sleep(0)
            remaining_ms = max(deadline_ms - now_ms, 0)
            sleep_s = 0.2 if remaining_ms > 3000 else 0.05 if remaining_ms > 1000 else 0.01
            await asyncio.sleep(sleep_s)

    async def _retry_missing_warmup_channels(self):
        self._last_warmup_retry_ms = self._exchange_now_ms()

        trading_ready_getter = getattr(self._exchange, "is_trading_channel_ready", None)
        trading_ready = bool(trading_ready_getter()) if callable(trading_ready_getter) else True
        if not trading_ready:
            prepare_channel = getattr(self._exchange, "prepare_trading_channel", None)
            if callable(prepare_channel):
                self._launch_background_warmup_task(
                    "_prepare_channel_task",
                    lambda: prepare_channel(self._task.symbol),
                    "trading channel warmup retry",
                )

        market_ready_getter = getattr(self._exchange, "is_market_trades_connected", None)
        market_ready = bool(market_ready_getter(self._task.symbol)) if callable(market_ready_getter) else self._market_trade_feed_active
        if not market_ready:
            self._launch_background_warmup_task(
                "_market_trade_connect_task",
                self._start_market_trade_feed,
                "market trade warmup retry",
            )

        depth_ready_getter = getattr(self._exchange, "is_diff_depth_connected", None)
        depth_ready = bool(depth_ready_getter(self._task.symbol)) if callable(depth_ready_getter) else self._depth_feed_active
        if not depth_ready or self._local_orderbook is None:
            self._launch_background_warmup_task(
                "_depth_feed_connect_task",
                self._start_depth_feed,
                "depth warmup retry",
            )

    def _execution_channels_ready(self) -> bool:
        if not self._market_trade_feed_active or not self._depth_feed_active:
            return False
        if self._local_orderbook is None:
            return False

        trading_ready = True
        trading_ready_getter = getattr(self._exchange, "is_trading_channel_ready", None)
        if callable(trading_ready_getter):
            trading_ready = bool(trading_ready_getter())

        market_ready = True
        market_ready_getter = getattr(self._exchange, "is_market_trades_connected", None)
        if callable(market_ready_getter):
            market_ready = bool(market_ready_getter(self._task.symbol))

        depth_ready = True
        depth_ready_getter = getattr(self._exchange, "is_diff_depth_connected", None)
        if callable(depth_ready_getter):
            depth_ready = bool(depth_ready_getter(self._task.symbol))

        return bool(trading_ready and market_ready and depth_ready)

    def _execution_channel_diagnostics(self) -> dict:
        trading_ready_getter = getattr(self._exchange, "is_trading_channel_ready", None)
        market_ready_getter = getattr(self._exchange, "is_market_trades_connected", None)
        depth_ready_getter = getattr(self._exchange, "is_diff_depth_connected", None)
        rest_blocked_until_ms = int(getattr(self._exchange, "_rest_blocked_until_ms", 0) or 0)
        now_ms = self._exchange_now_ms()

        return {
            "trading_channel": bool(trading_ready_getter()) if callable(trading_ready_getter) else True,
            "market_ws": bool(market_ready_getter(self._task.symbol)) if callable(market_ready_getter) else self._market_trade_feed_active,
            "depth_ws": bool(depth_ready_getter(self._task.symbol)) if callable(depth_ready_getter) else self._depth_feed_active,
            "local_orderbook": self._local_orderbook is not None,
            "pending_depth_events": len(self._pending_depth_events),
            "depth_bootstrap_running": bool(self._depth_bootstrap_task and not self._depth_bootstrap_task.done()),
            "depth_resync_running": bool(self._depth_resync_task and not self._depth_resync_task.done()),
            "rest_blocked": rest_blocked_until_ms > now_ms,
            "rest_blocked_until_ms": rest_blocked_until_ms or None,
        }

    @staticmethod
    def _format_execution_channel_diagnostics(diagnostics: dict) -> str:
        ordered_keys = (
            "trading_channel",
            "market_ws",
            "depth_ws",
            "local_orderbook",
            "pending_depth_events",
            "depth_bootstrap_running",
            "depth_resync_running",
            "rest_blocked",
            "rest_blocked_until_ms",
        )
        return " ".join(f"{key}={diagnostics.get(key)!r}" for key in ordered_keys)

    async def _run_phase_qualification(self) -> bool:
        """Qualification phase. Decide whether to trade, skip, or force in test mode."""
        from storage.models import TradeStatus

        self._set_state(TaskState.HEATMAP)

        confidence = str((self._analysis_result or {}).get("confidence", "none"))
        heatmap_score = float((self._heatmap_best_zone or {}).get("score", 0.0) or 0.0)
        threshold = float(getattr(self._task, "lc_heatmap_threshold", 8.0) or 8.0)
        test_mode = bool(getattr(self._task, "lc_test_mode", False))

        if test_mode:
            self._qualification_decision = "forced"
            self._log_nowait(
                f"Qualification: FORCED TEST MODE | confidence={confidence} | heatmap={heatmap_score:.2f}"
            )
            return True

        if confidence in {"medium", "high"} or heatmap_score >= threshold:
            self._qualification_decision = "trade"
            self._log_nowait(
                f"Qualification: TRADE | confidence={confidence} | heatmap={heatmap_score:.2f}/{threshold:.2f}"
            )
            return True

        self._qualification_decision = "skip"
        self._log_nowait(
            f"Qualification: SKIP | confidence={confidence} | heatmap={heatmap_score:.2f}/{threshold:.2f}",
            "WARNING",
        )
        if self._trade_record:
            self._trade_record.status = TradeStatus.NO_TRADE.value
        self._set_state(TaskState.DONE)
        return False

    async def _run_phase_3_ladder_placement(self):
        """Ladder Placement Phase."""
        self._log_nowait("Phase 3: Placing ladder orders...")
        await self._sync_exchange_clock()

        ref_price = await self._resolve_reference_price()
        if not ref_price:
            raise ValueError(f"Could not get mark price for {self._task.symbol}")

        funding = self._effective_funding_rate()
        expected_drop_mult = self._effective_drop_multiple()
        drop_pct = abs(funding) * expected_drop_mult
        zone_width_pct = float(getattr(self._task, "lc_zone_width_pct", 0.5) or 0.5)
        ladder_count = getattr(self._task, "lc_ladder_count", 3)
        ladder_weights = getattr(self._task, "lc_ladder_weights", [0.2, 0.3, 0.5])

        if len(ladder_weights) != ladder_count:
            ladder_weights = [1.0 / ladder_count] * ladder_count

        tick_size = self._task.tick_size
        info = await self._exchange.get_exchange_info(self._task.symbol)
        step_size = info.get("step_size", 0.0) if info else 0.0
        qty_prec = info.get("quantity_precision", 3) if info else 3

        zone_top = ref_price * (1.0 - drop_pct)
        zone_bottom = ref_price * (1.0 - (drop_pct + (abs(funding) * zone_width_pct)))

        if self._heatmap_best_zone and str(self._heatmap_best_zone.get("quality")) == "strong":
            heatmap_top = float(self._heatmap_best_zone.get("price_top", zone_top))
            heatmap_bottom = float(self._heatmap_best_zone.get("price_bottom", zone_bottom))
            overlap_top = min(zone_top, heatmap_top)
            overlap_bottom = max(zone_bottom, heatmap_bottom)
            if overlap_top > overlap_bottom:
                zone_top = overlap_top
                zone_bottom = overlap_bottom

        self._planned_flush_zone = {
            "price_top": zone_top,
            "price_bottom": zone_bottom,
        }

        orders_to_place: list[LadderOrderState] = []
        for i in range(ladder_count):
            if ladder_count == 1:
                raw_price = zone_top
            else:
                ratio = i / (ladder_count - 1)
                raw_price = zone_top + ((zone_bottom - zone_top) * ratio)
            order_price = round(raw_price / tick_size) * tick_size
            order_price = round(order_price, 8)

            raw_qty = self._task.quantity * ladder_weights[i]
            if step_size > 0:
                raw_qty = round(raw_qty / step_size) * step_size
            order_qty = round(raw_qty, qty_prec)

            if order_qty > 0:
                orders_to_place.append(LadderOrderState(price=order_price, quantity=order_qty))

        async def _submit_order(order: LadderOrderState):
            self._log_nowait(f"Placing BUY Limit: {order.quantity} @ {order.price:.5f}")
            return await self._exchange.place_limit_order(
                self._task.symbol,
                "BUY",
                order.price,
                order.quantity,
            )

        results = await asyncio.gather(
            *[_submit_order(order) for order in orders_to_place],
            return_exceptions=True,
        )
        self._ladder_orders = []
        for idx, (order, result) in enumerate(zip(orders_to_place, results)):
            if isinstance(result, Exception):
                logger.error(f"Failed to place ladder order {idx}: {result}")
                continue
            if result and result.order_id:
                order.order_id = result.order_id
                self._ladder_orders.append(order)

        self._set_state(TaskState.LADDER_PLACED)

    async def _run_phase_4_blackout(self):
        """Blackout tracking phase. Track shadow position using tape."""
        self._set_state(TaskState.WAITING_FILL)
        self._log_nowait("Phase 4: Entering Blackout window...")

        t0_ms = int(self._task.t0_time.timestamp() * 1000)
        blackout_len = getattr(self._task, "lc_blackout_s", 3.0)
        end_blackout_ms = t0_ms + int(blackout_len * 1000)

        while True:
            if self._cancelled:
                return
            now_ms = self._exchange_now_ms()
            if now_ms >= end_blackout_ms:
                break
            await asyncio.sleep(0.01)

    async def _run_phase_5_reconciliation(self):
        """Reconciliation Phase. Verify exchange state.

        After blackout, fills may still be settling on the exchange side
        (Binance positionRisk can lag 200-1000ms behind a fresh fill).
        When the shadow position inferred fills during blackout but the
        first exposure check returns 0, we retry up to 3 times with
        increasing backoff to avoid a premature NO_TRADE that leaves a
        real position unmanaged.
        """
        from storage.models import TradeStatus

        self._set_state(TaskState.RECONCILING)
        self._log_nowait("Phase 5: Blackout over. Reconciliation...")

        self._log_nowait("Cancelling unfilled ladder orders...")
        await self._exchange.cancel_all_orders(self._task.symbol)

        await asyncio.sleep(0.5)

        # Retry exposure check when we have reason to believe a fill is in-flight.
        inferred_qty = float(getattr(self._shadow, "inferred_qty", 0.0) or 0.0)
        max_retries = 3 if inferred_qty > 0 else 1
        retry_delays = [0.5, 1.0, 1.5]  # seconds between retries

        exposure = None
        for attempt in range(max_retries):
            exposure = await self._exchange.get_symbol_exposure(self._task.symbol)
            if exposure:
                pos_qty = float(exposure.get("position_qty", 0.0) or 0.0)
                if pos_qty != 0.0:
                    break  # found the position
                if attempt < max_retries - 1:
                    delay = retry_delays[attempt] if attempt < len(retry_delays) else 1.0
                    self._log_nowait(
                        f"Recon retry {attempt + 1}/{max_retries}: position_qty=0 but "
                        f"inferred_qty={inferred_qty:.6f}. Waiting {delay:.1f}s..."
                    )
                    await asyncio.sleep(delay)
            else:
                if attempt < max_retries - 1:
                    await asyncio.sleep(0.5)

        if exposure:
            self._shadow_position_qty = float(exposure.get("position_qty", 0.0))
            self._shadow.reconcile(
                position_qty=self._shadow_position_qty,
                entry_price=float(exposure.get("entry_price", 0.0) or 0.0),
            )
            self._log_nowait(f"Reconciled position quantity: {self._shadow_position_qty}")
            if self._shadow_position_qty == 0 and self._trade_record:
                if self._blackout_emergency_close_sent:
                    self._trade_record.status = TradeStatus.FAILED.value
                    self._trade_record.entry_price = self._shadow.vwap or self._trade_record.entry_price
                    self._trade_record.close_price = self._last_tape_price or self._trade_record.close_price
                else:
                    self._trade_record.status = TradeStatus.NO_TRADE.value
        else:
            self._log_nowait("Failed to fetch position, using 0.")
            self._shadow_position_qty = 0.0
            self._shadow.reconcile(0.0, 0.0)
            if self._trade_record:
                if self._blackout_emergency_close_sent:
                    self._trade_record.status = TradeStatus.FAILED.value
                    self._trade_record.entry_price = self._shadow.vwap or self._trade_record.entry_price
                    self._trade_record.close_price = self._last_tape_price or self._trade_record.close_price
                else:
                    self._trade_record.status = TradeStatus.NO_TRADE.value

    async def _run_phase_6_management(self):
        """Management Phase. SL / TP and trailing profit protection until exit."""
        self._log_nowait("Phase 6: Managing position...")

        from storage.models import TradeStatus

        if self._shadow_position_qty == 0:
            self._log_nowait("No position filled during blackout.")
            self._set_state(TaskState.DONE)
            if self._trade_record and self._trade_record.status == TradeStatus.FAILED.value:
                return
            if self._trade_record and self._trade_record.status != TradeStatus.NO_TRADE.value:
                self._trade_record.status = TradeStatus.NO_TRADE.value
            return

        self._set_state(TaskState.MANAGING)

        confirmed_qty = float(self._shadow.confirmed_qty or 0.0)
        managed_qty = abs(confirmed_qty) if confirmed_qty > 0 else abs(self._shadow_position_qty)

        exposure = await self._exchange.get_symbol_exposure(self._task.symbol)
        entry_price = float(self._shadow.confirmed_entry_price or 0.0)
        if entry_price <= 0 and exposure:
            entry_price = float(exposure.get("entry_price", 0.0) or 0.0)

        if entry_price <= 0:
            ref = await self._exchange.get_mark_price(self._task.symbol)
            entry_price = ref or 0.0

        if entry_price <= 0:
            self._log_nowait("Cannot determine entry price! Emergency close.")
            await self._exchange.market_close(self._task.symbol, "SELL", managed_qty)
            self._set_state(TaskState.DONE)
            return

        if self._trade_record:
            self._trade_record.entry_price = entry_price

        funding = self._effective_funding_rate()
        expected_drop_mult = self._effective_drop_multiple()
        median_reb = self._analysis_result.get("median_rebound_ratio", 0.5)

        drop_pct = abs(funding) * expected_drop_mult
        rebound_pct = drop_pct * median_reb

        sl_pct = getattr(self._task, "lc_stop_loss_pct", 0.02)
        tp_factor = getattr(self._task, "lc_take_profit_factor", 0.8)
        act_factor = getattr(self._task, "lc_profit_activation", 0.5)
        lock_factor = getattr(self._task, "lc_profit_lock", 0.5)

        tp_pct = rebound_pct * tp_factor
        activation_pct = tp_pct * act_factor
        lock_pct = tp_pct * lock_factor

        tp_price = entry_price * (1 + tp_pct)
        activation_price = entry_price * (1 + activation_pct)
        lock_price = entry_price * (1 + lock_pct)
        sl_price = entry_price * (1 - sl_pct)

        self._log_nowait(
            f"Management Goals: Entry={entry_price:.5f} | SL={sl_price:.5f} (-{sl_pct*100:.1f}%) | TP={tp_price:.5f} (+{tp_pct*100:.1f}%)"
        )
        self._log_nowait(
            f"Trailing Lock: Activate at {activation_price:.5f}, Lock at {lock_price:.5f}"
        )

        if self._is_l1():
            await self._run_l1_management_loop(
                managed_qty=managed_qty,
                sl_price=sl_price,
                tp_price=tp_price,
            )
            return

        protection_active = False
        best_price = entry_price

        start_manage_time = time.time()
        timeout_s = float(getattr(self._task, "lc_management_timeout_s", 60.0 * 5) or (60.0 * 5))

        while not self._cancelled:
            if time.time() - start_manage_time > timeout_s:
                self._log_nowait("Management timeout reached (5m). Force closing.")
                break

            mark = await self._exchange.get_mark_price(self._task.symbol)
            if not mark:
                await asyncio.sleep(0.5)
                continue

            if mark >= tp_price:
                self._log_nowait(f"Take Profit hit! Mark={mark:.5f} >= TP={tp_price:.5f}")
                if self._trade_record:
                    self._trade_record.close_price = mark
                break

            if not protection_active and mark <= sl_price:
                self._log_nowait(f"Stop Loss hit! Mark={mark:.5f} <= SL={sl_price:.5f}")
                if self._trade_record:
                    self._trade_record.close_price = mark
                break

            if mark >= activation_price:
                if not protection_active:
                    protection_active = True
                    self._log_nowait(
                        f"Profit Protection Activated! Activation={activation_price:.5f}"
                    )
                if mark > best_price:
                    best_price = mark
                achieved_profit = best_price - entry_price
                virtual_stop = entry_price + achieved_profit * (1 - lock_factor)
                virtual_stop = max(virtual_stop, activation_price)
                if mark <= virtual_stop:
                    self._log_nowait(
                        f"Trailing stop hit! Mark={mark:.5f} <= virtual_stop={virtual_stop:.5f}"
                    )
                    if self._trade_record:
                        self._trade_record.close_price = mark
                    break

            await asyncio.sleep(0.2)

        self._log_nowait("Closing Managed Position...")
        close_result = await self._exchange.market_close(self._task.symbol, "SELL", managed_qty)

        # Verify the close actually went through (same guard as L1).
        close_status = str(getattr(close_result, "status", "") or "").upper()
        if close_status in ("NO_POSITION", "ERROR"):
            self._log_nowait(
                f"L market_close returned {close_status}. Verifying exposure...",
                "WARNING",
            )
            await asyncio.sleep(0.5)
            exposure_fn = getattr(self._exchange, "get_symbol_exposure", None)
            if callable(exposure_fn):
                exposure = await exposure_fn(self._task.symbol)
                pos_qty = float((exposure or {}).get("position_qty", 0.0) or 0.0)
                if abs(pos_qty) > 0:
                    close_side = "SELL" if pos_qty > 0 else "BUY"
                    self._log_nowait(
                        f"L residual position found: qty={pos_qty:.6f}. Retrying close ({close_side})...",
                        "WARNING",
                    )
                    await self._exchange.market_close(
                        self._task.symbol, close_side, abs(pos_qty),
                        suppress_reduceonly_reject_log=True,
                    )

        self._set_state(TaskState.DONE)
        self._trade_record.status = TradeStatus.SUCCESS.value

    async def _run_l1_management_loop(
        self,
        *,
        managed_qty: float,
        sl_price: float,
        tp_price: float,
    ):
        """Simplified L1 management: TP/SL or fixed short timeout, no trailing."""
        from storage.models import TradeStatus

        timeout_s = float(getattr(self._task, "lc_management_timeout_s", 3.0) or 3.0)
        started_at = time.time()
        last_mark: Optional[float] = None

        while not self._cancelled:
            if time.time() - started_at > timeout_s:
                self._log_nowait(f"L1 management timeout reached ({timeout_s:.3f}s). Force closing.")
                break

            mark = await self._exchange.get_mark_price(self._task.symbol)
            if not mark:
                await asyncio.sleep(0.2)
                continue

            last_mark = float(mark)
            if last_mark >= tp_price:
                self._log_nowait(f"L1 take profit hit: Mark={last_mark:.5f} >= TP={tp_price:.5f}")
                break
            if last_mark <= sl_price:
                self._log_nowait(f"L1 stop loss hit: Mark={last_mark:.5f} <= SL={sl_price:.5f}")
                break

            await asyncio.sleep(0.2)

        if self._trade_record and last_mark is not None:
            self._trade_record.close_price = last_mark

        self._log_nowait("L1 closing managed position...")
        close_result = await self._exchange.market_close(self._task.symbol, "SELL", managed_qty)

        # Verify the close actually went through. On Binance, reduceOnly can
        # return NO_POSITION if the position hasn't settled yet or if there's
        # a side mismatch. In that case we must retry with an exposure check.
        close_status = str(getattr(close_result, "status", "") or "").upper()
        if close_status in ("NO_POSITION", "ERROR"):
            self._log_nowait(
                f"L1 market_close returned {close_status}. Verifying exposure...",
                "WARNING",
            )
            await asyncio.sleep(0.5)
            exposure_fn = getattr(self._exchange, "get_symbol_exposure", None)
            if callable(exposure_fn):
                exposure = await exposure_fn(self._task.symbol)
                pos_qty = float((exposure or {}).get("position_qty", 0.0) or 0.0)
                if abs(pos_qty) > 0:
                    close_side = "SELL" if pos_qty > 0 else "BUY"
                    self._log_nowait(
                        f"L1 residual position found: qty={pos_qty:.6f}. Retrying close ({close_side})...",
                        "WARNING",
                    )
                    await self._exchange.market_close(
                        self._task.symbol, close_side, abs(pos_qty),
                        suppress_reduceonly_reject_log=True,
                    )

        self._set_state(TaskState.DONE)
        self._trade_record.status = TradeStatus.SUCCESS.value

    async def _run_phase_7_post_trade_cleanup(self):
        """Final cleanup: cancel leftovers, reconcile income, and flatten residual exposure."""
        from storage.models import TradeStatus

        if not self._trade_record:
            return

        self._log_nowait("Phase 7: Post-trade cleanup...")

        def _open_orders_count(exposure: Optional[dict]) -> int:
            if not exposure:
                return 0
            value = exposure.get("open_orders_count", exposure.get("open_orders", 0))
            try:
                return max(0, int(value or 0))
            except (TypeError, ValueError):
                return 0

        async def _read_exposure() -> dict:
            exposure_getter = getattr(self._exchange, "get_symbol_exposure", None)
            if not callable(exposure_getter):
                return {}
            try:
                return dict(await exposure_getter(self._task.symbol) or {})
            except Exception as exc:
                logger.warning("Post-trade safety exposure check failed: %s", exc)
                return {}

        cancel_all = getattr(self._exchange, "cancel_all_orders", None)
        if callable(cancel_all):
            try:
                self._log_nowait("Post-trade cleanup: cancelling remaining orders...")
                await cancel_all(self._task.symbol)
            except Exception as exc:
                logger.warning("Post-trade cancel_all_orders failed: %s", exc)

        no_trade = self._trade_record.status == TradeStatus.NO_TRADE.value
        safety_wait_s = float(getattr(self._task, "lc_safety_wait_s", 5.0) or 0.0)
        # Always wait before the exposure check — even in NO_TRADE scenarios.
        # A lagging fill on Binance can appear 200-1000ms after cancel_all
        # returns, and skipping the wait in NO_TRADE was the root cause of
        # residual positions being missed (the fill arrives after finalize).
        if safety_wait_s > 0:
            await asyncio.sleep(safety_wait_s)

        # Retry exposure check up to 3 times with backoff to catch lagging fills.
        exposure = {}
        open_orders = 0
        residual_qty = 0.0
        for _attempt in range(3):
            exposure = await _read_exposure()
            open_orders = _open_orders_count(exposure)
            residual_qty = float((exposure or {}).get("position_qty", 0.0) or 0.0)
            if abs(residual_qty) > 0 or open_orders > 0:
                break  # found something — handle it below
            if _attempt < 2:
                await asyncio.sleep(0.5)

        self._log_nowait(
            f"Post-trade cleanup check: open_orders={open_orders} position_qty={residual_qty:.6f}"
        )

        if abs(residual_qty) > 0:
            self._log_nowait(
                f"Safety check found residual exposure: qty={residual_qty:.6f}. Emergency flatten.",
                "WARNING",
            )
            close_side = "SELL" if residual_qty > 0 else "BUY"
            await self._exchange.market_close(
                self._task.symbol,
                close_side,
                abs(residual_qty),
            )
            self._trade_record.status = TradeStatus.FAILED.value
            await asyncio.sleep(0.25)
            exposure = await _read_exposure()
            open_orders = _open_orders_count(exposure)
            residual_qty = float((exposure or {}).get("position_qty", 0.0) or 0.0)

        if open_orders > 0 and callable(cancel_all):
            self._log_nowait(
                f"Post-trade cleanup found remaining open orders: {open_orders}. Retrying cancel.",
                "WARNING",
            )
            try:
                await cancel_all(self._task.symbol)
            except Exception as exc:
                logger.warning("Post-trade retry cancel_all_orders failed: %s", exc)
            await asyncio.sleep(0.25)
            exposure = await _read_exposure()
            open_orders = _open_orders_count(exposure)
            residual_qty = float((exposure or {}).get("position_qty", 0.0) or 0.0)

        cleanup_open_orders = open_orders
        cleanup_residual_qty = residual_qty
        cleanup_ok = cleanup_open_orders == 0 and abs(cleanup_residual_qty) == 0
        if not cleanup_ok:
            self._trade_record.status = TradeStatus.FAILED.value

        if no_trade:
            if cleanup_ok:
                self._log_nowait("Post-trade cleanup: ALL DONE (open_orders=0 position_qty=0.000000)")
            else:
                self._log_nowait(
                    f"Post-trade cleanup incomplete: open_orders={cleanup_open_orders} "
                    f"position_qty={cleanup_residual_qty:.6f}",
                    "WARNING",
                )
            setattr(self._trade_record, "_post_trade_reconciled", True)
            return

        if (
            self._trade_record.status != TradeStatus.CANCELED.value
            and hasattr(self._exchange, "get_income_history")
            and any(
                value is None
                for value in (
                    self._trade_record.pnl,
                    self._trade_record.fee,
                    self._trade_record.funding_paid,
                )
            )
        ):
            wait_s = float(getattr(self._task, "lc_income_wait_s", 10.0) or 0.0)
            if wait_s > 0:
                await asyncio.sleep(wait_s)

            try:
                t0_ms = int(self._task.t0_time.timestamp() * 1000)
                start_time_ms = max(t0_ms - 30000, 0)
                income_data = await self._exchange.get_income_history(
                    self._task.symbol,
                    start_time_ms=start_time_ms,
                )
                if income_data:
                    pnl = 0.0
                    fee = 0.0
                    funding_paid = 0.0
                    for row in income_data:
                        income = float(row.get("income", 0.0) or 0.0)
                        income_type = str(row.get("incomeType", "") or "")
                        if income_type == "REALIZED_PNL":
                            pnl += income
                        elif income_type == "COMMISSION":
                            fee += income
                        elif income_type == "FUNDING_FEE":
                            funding_paid += income
                    self._trade_record.pnl = pnl
                    self._trade_record.fee = fee
                    self._trade_record.funding_paid = funding_paid
                    self._log_nowait(
                        f"Income reconciled: pnl={pnl:.4f} fee={fee:.4f} funding={funding_paid:.4f}"
                    )
            except Exception as exc:
                logger.warning("Post-trade income reconciliation failed: %s", exc)

        if cleanup_ok:
            self._log_nowait("Post-trade cleanup: ALL DONE (open_orders=0 position_qty=0.000000)")
        else:
            self._log_nowait(
                f"Post-trade cleanup incomplete: open_orders={cleanup_open_orders} "
                f"position_qty={cleanup_residual_qty:.6f}",
                "WARNING",
            )

        setattr(self._trade_record, "_post_trade_reconciled", True)

    def _finalize(self) -> TradeRecord:
        from storage.models import TradeStatus

        if self._cancelled:
            self._trade_record.status = TradeStatus.CANCELED.value
            self._log_nowait("LC Task Cancelled", "WARNING")

        self._trade_record.executed_at = datetime.now(timezone.utc).isoformat()
        return self._trade_record

    def _exchange_now_ms(self) -> int:
        return int(time.time() * 1000) + int(self._clock_offset_ms)

    def _exchange_now_dt(self) -> datetime:
        return datetime.fromtimestamp(self._exchange_now_ms() / 1000, tz=timezone.utc)

    async def _sync_exchange_clock(self):
        sync_time = getattr(self._exchange, "sync_time", None)
        if callable(sync_time):
            await sync_time()
        offset_getter = getattr(self._exchange, "get_time_offset_ms", None)
        if callable(offset_getter):
            self._clock_offset_ms = int(offset_getter() or 0)
        else:
            self._clock_offset_ms = int(getattr(self._exchange, "_time_offset_ms", 0) or 0)

    def _is_l1(self) -> bool:
        return str(getattr(self._task.strategy, "value", self._task.strategy)) == "L1"

    async def _resolve_reference_price(self) -> Optional[float]:
        if self._last_tape_price and self._last_tape_price > 0:
            return float(self._last_tape_price)
        return await self._exchange.get_mark_price(self._task.symbol)

    async def _on_market_trade(self, data: dict):
        price = float(data.get("price", 0) or 0.0)
        if price <= 0:
            return
        self._last_tape_price = price
        previous_inferred_qty = float(self._shadow.inferred_qty or 0.0)
        for order in self._ladder_orders:
            if price <= float(order.price):
                self._shadow.apply_inferred_fill(order)
        if (
            self._task.state == TaskState.WAITING_FILL
            and float(self._shadow.inferred_qty or 0.0) > previous_inferred_qty
        ):
            self._set_state(TaskState.BLACKOUT)
        await self._maybe_send_blackout_emergency_close(price)
        await self._update_heatmap_zone()

    async def _maybe_send_blackout_emergency_close(self, price: float):
        if self._blackout_emergency_close_sent:
            return
        if self._task.state not in {TaskState.WAITING_FILL, TaskState.BLACKOUT}:
            return
        inferred_qty = float(self._shadow.inferred_qty or 0.0)
        vwap = float(self._shadow.vwap or 0.0)
        if inferred_qty <= 0 or vwap <= 0:
            return
        sl_pct = float(getattr(self._task, "lc_stop_loss_pct", 0.02) or 0.02)
        stop_price = vwap * (1 - sl_pct)
        if price > stop_price:
            return

        self._blackout_emergency_close_sent = True
        self._log_nowait(
            f"Blackout emergency stop triggered: price={price:.5f} <= stop={stop_price:.5f}",
            "WARNING",
        )
        if self._trade_record:
            self._trade_record.entry_price = vwap
            self._trade_record.close_price = price
        try:
            await self._exchange.market_close(self._task.symbol, "SELL", inferred_qty)
        except Exception as exc:
            logger.warning("Blackout emergency close failed: %s", exc)

    async def _start_depth_feed(self):
        depth_ready_getter = getattr(self._exchange, "is_diff_depth_connected", None)
        is_connected = bool(depth_ready_getter(self._task.symbol)) if callable(depth_ready_getter) else False
        if self._depth_feed_active and is_connected and self._local_orderbook is not None:
            return
        snapshot_getter = getattr(self._exchange, "get_depth_snapshot", None)
        connector = getattr(self._exchange, "connect_diff_depth", None)
        if not callable(snapshot_getter) or not callable(connector):
            return

        if not is_connected:
            await connector(self._task.symbol, self._on_diff_depth_event)
            is_connected = True
        self._depth_feed_active = bool(is_connected)

        await self._ensure_depth_snapshot_bootstrap()

    async def _stop_depth_feed(self):
        await self._cancel_depth_bootstrap_task()
        await self._cancel_depth_resync_task()
        if not self._depth_feed_active:
            return
        disconnector = getattr(self._exchange, "disconnect_diff_depth", None)
        if callable(disconnector):
            await disconnector(self._task.symbol)
        self._depth_feed_active = False
        self._local_orderbook = None
        self._pending_depth_events.clear()

    async def _on_diff_depth_event(self, data: dict):
        if not self._local_orderbook:
            self._pending_depth_events.append(dict(data))
            await self._ensure_depth_snapshot_bootstrap()
            return
        applied = self._local_orderbook.apply_diff(data)
        if not applied:
            self._local_orderbook = None
            self._pending_depth_events.clear()
            self._pending_depth_events.append(dict(data))
            self._depth_resync_backoff_until_ms = self._exchange_now_ms() + 1000
            self._schedule_depth_snapshot_resync()
            return
        await self._update_heatmap_zone()

    async def _update_heatmap_zone(self):
        if not self._local_orderbook:
            return
        reference_price = self._last_tape_price
        if not reference_price or reference_price <= 0:
            reference_price = await self._exchange.get_mark_price(self._task.symbol)
        if not reference_price or reference_price <= 0:
            return
        self._heatmap_best_zone = self._heatmap.update(
            self._local_orderbook,
            float(reference_price),
            self._effective_funding_rate(),
        )

    def _effective_funding_rate(self) -> float:
        return abs(float(getattr(self._task, "funding_rate", 0.0) or 0.0))

    def _effective_drop_multiple(self) -> float:
        test_mode = bool(getattr(self._task, "lc_test_mode", False))
        if test_mode:
            override = float(getattr(self._task, "lc_test_drop_multiple", 0.0) or 0.0)
            if override > 0:
                return override
        return float((self._analysis_result or {}).get("median_drop_multiple", 1.0) or 1.0)

    def _prewarm_lead_seconds(self) -> float:
        return float(getattr(self._task, "lc_prewarm_s", 30.0) or 30.0)

    async def _start_market_trade_feed(self):
        market_ready_getter = getattr(self._exchange, "is_market_trades_connected", None)
        is_connected = bool(market_ready_getter(self._task.symbol)) if callable(market_ready_getter) else False
        if self._market_trade_feed_active and is_connected:
            return
        connector = getattr(self._exchange, "connect_market_trades", None)
        if callable(connector):
            await connector(self._task.symbol, self._on_market_trade)
            self._market_trade_feed_active = True

    def _launch_background_warmup_task(self, attr_name: str, coro_factory: Callable[[], Any], label: str):
        existing = getattr(self, attr_name, None)
        if existing and not existing.done():
            return existing

        async def _runner():
            try:
                return await coro_factory()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("%s failed: %s", label, repr(exc))
            finally:
                setattr(self, attr_name, None)

        task = asyncio.create_task(_runner())
        setattr(self, attr_name, task)
        return task

    async def _cancel_background_warmup_tasks(self):
        for attr_name in (
            "_clock_sync_task",
            "_prepare_channel_task",
            "_market_trade_connect_task",
            "_depth_feed_connect_task",
        ):
            task = getattr(self, attr_name, None)
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            setattr(self, attr_name, None)

    async def _stop_market_trade_feed(self):
        if not self._market_trade_feed_active:
            return
        disconnector = getattr(self._exchange, "disconnect_market_trades", None)
        if callable(disconnector):
            await disconnector(self._task.symbol)
        self._market_trade_feed_active = False

    async def _ensure_depth_snapshot_bootstrap(self):
        if self._local_orderbook is not None:
            return
        if self._exchange_now_ms() < self._depth_resync_backoff_until_ms:
            return
        if self._depth_bootstrap_task and not self._depth_bootstrap_task.done():
            return

        async def _runner():
            snapshot_getter = getattr(self._exchange, "get_depth_snapshot", None)
            if not callable(snapshot_getter):
                return

            snapshot = await snapshot_getter(self._task.symbol, limit=1000)
            if not snapshot:
                self._depth_resync_backoff_until_ms = self._exchange_now_ms() + 2000
                diagnostics = self._execution_channel_diagnostics()
                self._log_nowait(
                    "Depth bootstrap did not receive an initial snapshot. "
                    f"Waiting for resync. {self._format_execution_channel_diagnostics(diagnostics)}",
                    "WARNING",
                )
                self._schedule_depth_snapshot_resync()
                return

            book = LocalOrderbook()
            book.apply_snapshot(
                bids=snapshot.get("bids", []),
                asks=snapshot.get("asks", []),
                last_update_id=int(snapshot.get("lastUpdateId", 0) or 0),
            )

            buffered = list(self._pending_depth_events)
            self._pending_depth_events.clear()
            replayed_events = 0
            skipped_stale_events = 0
            for event in buffered:
                update_id = int(event.get("u", 0) or 0)
                if update_id <= int(book.last_update_id or 0):
                    skipped_stale_events += 1
                    continue
                if not book.apply_diff(event):
                    self._depth_resync_backoff_until_ms = self._exchange_now_ms() + 1000
                    self._pending_depth_events.append(event)
                    self._log_nowait(
                        "Depth bootstrap replay detected a sequence gap after snapshot. "
                        f"Scheduling resync (snapshot_last_update_id={book.last_update_id}, "
                        f"event_U={event.get('U')}, event_u={event.get('u')}, "
                        f"skipped_stale_events={skipped_stale_events}, replayed_events={replayed_events})",
                        "WARNING",
                    )
                    self._schedule_depth_snapshot_resync()
                    return
                replayed_events += 1

            self._local_orderbook = book
            self._depth_resync_backoff_until_ms = 0
            self._log_nowait(
                "Depth bootstrap complete: local orderbook ready "
                f"(last_update_id={book.last_update_id}, replayed_events={replayed_events}, "
                f"skipped_stale_events={skipped_stale_events})"
            )
            await self._update_heatmap_zone()

        self._depth_bootstrap_task = asyncio.create_task(_runner())
        try:
            await self._depth_bootstrap_task
        finally:
            self._depth_bootstrap_task = None

    async def _cancel_depth_bootstrap_task(self):
        if self._depth_bootstrap_task and not self._depth_bootstrap_task.done():
            self._depth_bootstrap_task.cancel()
            try:
                await self._depth_bootstrap_task
            except asyncio.CancelledError:
                pass
        self._depth_bootstrap_task = None

    def _schedule_depth_snapshot_resync(self):
        if self._depth_resync_task and not self._depth_resync_task.done():
            return

        async def _runner():
            try:
                wait_ms = max(self._depth_resync_backoff_until_ms - self._exchange_now_ms(), 0)
                if wait_ms > 0:
                    await asyncio.sleep(wait_ms / 1000.0)
                if self._depth_feed_active and self._local_orderbook is None:
                    await self._ensure_depth_snapshot_bootstrap()
            except asyncio.CancelledError:
                raise
            finally:
                self._depth_resync_task = None

        self._depth_resync_task = asyncio.create_task(_runner())

    async def _cancel_depth_resync_task(self):
        if self._depth_resync_task and not self._depth_resync_task.done():
            self._depth_resync_task.cancel()
            try:
                await self._depth_resync_task
            except asyncio.CancelledError:
                pass
        self._depth_resync_task = None

    def _build_lc_analysis_payload(self) -> dict:
        analysis = self._analysis_result or {}
        payload = {
            "event_count": int(analysis.get("event_count", 0) or 0),
            "confidence": analysis.get("confidence", "none"),
            "history_source": analysis.get("history_source", "none"),
            "median_drop": analysis.get("median_drop_multiple"),
            "median_rebound": analysis.get("median_rebound_ratio"),
            "decision": self._qualification_decision,
        }

        if self._heatmap_best_zone:
            price_top = self._heatmap_best_zone.get("price_top")
            price_bottom = self._heatmap_best_zone.get("price_bottom")
            if price_top is not None and price_bottom is not None:
                payload["flush_zone_top"] = float(price_top)
                payload["flush_zone_bottom"] = float(price_bottom)
                payload["flush_zone"] = f"{float(price_top):.2f} - {float(price_bottom):.2f}"
            payload["heatmap_quality"] = self._heatmap_best_zone.get("quality")
            payload["heatmap_score"] = self._heatmap_best_zone.get("score")
        elif self._planned_flush_zone:
            payload["flush_zone_top"] = float(self._planned_flush_zone["price_top"])
            payload["flush_zone_bottom"] = float(self._planned_flush_zone["price_bottom"])
            payload["flush_zone"] = (
                f"{float(self._planned_flush_zone['price_top']):.2f} - "
                f"{float(self._planned_flush_zone['price_bottom']):.2f}"
            )

        return payload

    def _set_state(self, state: TaskState):
        self._task.state = state
        if self._status_callback:
            asyncio.create_task(
                self._status_callback(
                    self._task.id,
                    {
                        "state": state.value,
                        "exchange": self._task.exchange,
                        "symbol": self._task.symbol,
                        "instrument": self._task.instrument_label,
                        "quantity": self._task.quantity,
                        "funding_rate": self._task.funding_rate,
                        "ff_pct": self._task.ff_pct,
                        "notional_usdt": self._task.notional_usdt,
                        "t0_time": self._task.t0_time.isoformat(),
                        "strategy": self._task.strategy.value,
                        "lc_analysis": self._build_lc_analysis_payload(),
                    },
                )
            )

    def _log_nowait(self, message: str, level: str = "INFO"):
        ts = self._exchange_now_dt().strftime("%H:%M:%S.%f")[:-3]
        full_msg = f"[{ts}] [{self._task.id[:8]}] [{self._task.instrument_label}] {message}"
        logger.info(full_msg)
        if self._log_callback:
            try:
                asyncio.create_task(self._log_callback(full_msg, level))
            except Exception:
                pass
