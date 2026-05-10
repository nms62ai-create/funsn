"""Manual spread execution service."""

from __future__ import annotations

import asyncio
import logging
import uuid
from decimal import Decimal, ROUND_DOWN
from datetime import datetime, timezone
from types import SimpleNamespace

from storage.spread_models import SpreadPosition, SpreadPositionLeg

logger = logging.getLogger(__name__)


class SpreadExecutionService:
    def __init__(
        self,
        repository,
        exchanges: dict[str, object],
        now_provider=None,
        entry_sync_window_ms: int = 250,
        execution_poll_interval_ms: int = 25,
    ):
        self._repository = repository
        self._exchanges = exchanges
        self._now_provider = now_provider or (lambda: datetime.now(timezone.utc))
        self._entry_sync_window_ms = max(1, int(entry_sync_window_ms or 250))
        self._execution_poll_interval_ms = max(1, int(execution_poll_interval_ms or 25))
        self._prewarm_tasks: dict[str, asyncio.Task] = {}
        self._prewarm_user_data_callbacks: dict[str, object] = {}

    def _now(self) -> datetime:
        return self._now_provider()

    @staticmethod
    def _exchange_name(exchange: object) -> str:
        return str(getattr(exchange, "name", "") or "").lower()

    def _now_ms(self) -> int:
        return int(self._now().timestamp() * 1000)

    def _client_latency_ms(self, client_clicked_at_ms: int | None) -> int | None:
        if client_clicked_at_ms is None:
            return None
        return max(0, self._now_ms() - int(client_clicked_at_ms))

    @staticmethod
    def _coerce_optional_int(value) -> int | None:
        try:
            return int(value)
        except Exception:
            return None

    @staticmethod
    def _resolve_trace_id(payload: dict | None, prefix: str) -> str:
        if isinstance(payload, dict):
            trace_id = str(payload.get("client_trace_id", "") or "").strip()
            if trace_id:
                return trace_id
        return f"{prefix}-{uuid.uuid4().hex[:12]}"

    @staticmethod
    def _elapsed_ms(started_at: float) -> int:
        return int((asyncio.get_running_loop().time() - started_at) * 1000)

    @staticmethod
    def _result_source(result) -> str:
        return str(getattr(result, "_source", "") or "")

    def _attach_trace_metadata(self, payload: dict, *, trace_id: str, client_clicked_at_ms: int | None) -> dict:
        enriched = dict(payload or {})
        enriched["trace_id"] = trace_id
        if client_clicked_at_ms is not None:
            enriched["client_clicked_at_ms"] = client_clicked_at_ms
            enriched["client_to_service_ms"] = self._client_latency_ms(client_clicked_at_ms)
        return enriched

    def _log_order_result(
        self,
        event_name: str,
        *,
        trace_id: str,
        leg_role: str,
        exchange_name: str,
        symbol: str,
        result,
        elapsed_ms: int | None = None,
    ) -> None:
        logger.info(
            "%s trace_id=%s leg=%s exchange=%s symbol=%s status=%s order_id=%s client_order_id=%s filled_qty=%s filled_price=%s source=%s elapsed_ms=%s",
            event_name,
            trace_id,
            leg_role,
            exchange_name,
            symbol,
            str(getattr(result, "status", "") or ""),
            str(getattr(result, "order_id", "") or ""),
            str(getattr(result, "client_order_id", "") or ""),
            getattr(result, "filled_qty", None),
            getattr(result, "filled_price", None),
            self._result_source(result),
            elapsed_ms,
        )

    @staticmethod
    def _is_full_fill(order_status: str, filled_qty: float, target_qty: float) -> bool:
        status = str(order_status or "").upper()
        return status == "FILLED" and float(filled_qty or 0) >= float(target_qty or 0)

    @staticmethod
    def _is_partial_fill(order_status: str, filled_qty: float, target_qty: float) -> bool:
        status = str(order_status or "").upper()
        safe_filled = float(filled_qty or 0)
        safe_target = float(target_qty or 0)
        if status == "PARTIALLY_FILLED":
            return True
        return status == "FILLED" and safe_target > 0 and 0 < safe_filled < safe_target

    @staticmethod
    def _is_explicit_partial_status(order_status: str) -> bool:
        return str(order_status or "").upper() == "PARTIALLY_FILLED"

    @staticmethod
    def _compute_leg_price_pnl(leg: SpreadPositionLeg, close_price: float | None = None) -> float:
        qty = float(leg.close_filled_quantity or leg.entry_filled_quantity or leg.target_quantity or 0)
        entry_price = float(leg.entry_average_price or leg.entry_limit_price or 0)
        exit_price = float(close_price or leg.close_average_price or 0)
        if qty <= 0 or entry_price <= 0 or exit_price <= 0:
            return 0.0
        if leg.leg_role == "LONG":
            return (exit_price - entry_price) * qty
        return (entry_price - exit_price) * qty

    @staticmethod
    def _remaining_close_quantity(leg: SpreadPositionLeg) -> float:
        opened_qty = abs(float(leg.entry_filled_quantity or leg.target_quantity or 0))
        closed_qty = abs(float(leg.close_filled_quantity or 0))
        return max(0.0, opened_qty - closed_qty)

    @staticmethod
    def _entry_spread_pct(long_price: float, short_price: float) -> float:
        if not long_price:
            return 0.0
        return ((float(short_price) - float(long_price)) / float(long_price)) * 100.0

    @staticmethod
    def _close_side(entry_side: str) -> str:
        return "SELL" if str(entry_side).upper() == "BUY" else "BUY"

    @staticmethod
    def _entry_order_type(payload: dict) -> str:
        return str(payload.get("entry_order_type", "MARKET") or "MARKET").upper()

    @staticmethod
    def _sum_income(rows: list[dict]) -> tuple[float, float]:
        realized = 0.0
        fees = 0.0
        for row in rows or []:
            income_type = str(row.get("incomeType", "")).upper()
            try:
                amount = float(row.get("income", 0) or 0)
            except Exception:
                amount = 0.0
            if income_type == "REALIZED_PNL":
                realized += amount
            elif income_type == "COMMISSION":
                fees += abs(amount)
        return realized, fees

    @staticmethod
    def _open_orders_from_exposure(exposure: dict | None) -> int:
        if not exposure:
            return 0
        for key in ("open_orders", "open_orders_count"):
            try:
                return int(exposure.get(key, 0) or 0)
            except Exception:
                continue
        return 0

    @staticmethod
    def _result_namespace(
        *,
        order_id: str = "",
        client_order_id: str | None = None,
        status: str = "",
        filled_price: float | None = None,
        filled_qty: float | None = None,
    ):
        return SimpleNamespace(
            order_id=order_id,
            client_order_id=client_order_id,
            status=str(status or "").upper(),
            filled_price=filled_price,
            filled_qty=filled_qty,
        )

    def _merge_results(self, current, incoming):
        if incoming is None:
            return current
        return self._result_namespace(
            order_id=getattr(incoming, "order_id", None) or getattr(current, "order_id", ""),
            client_order_id=getattr(incoming, "client_order_id", None) or getattr(current, "client_order_id", None),
            status=getattr(incoming, "status", None) or getattr(current, "status", ""),
            filled_price=(
                getattr(incoming, "filled_price", None)
                if getattr(incoming, "filled_price", None) not in (None, "", 0, 0.0)
                else getattr(current, "filled_price", None)
            ),
            filled_qty=(
                float(getattr(incoming, "filled_qty", 0) or 0)
                if getattr(incoming, "filled_qty", None) not in (None, "", 0, 0.0)
                else getattr(current, "filled_qty", None)
            ),
        )

    def _event_matches_order(self, event: dict, *, symbol: str, order_id: str | None, client_order_id: str | None) -> bool:
        order = event.get("o", {}) if isinstance(event, dict) else {}
        if str(order.get("s", "")).upper() != str(symbol or "").upper():
            return False
        event_order_id = str(order.get("i", "") or "")
        event_client_order_id = str(order.get("c", "") or "")
        if order_id and event_order_id and event_order_id == str(order_id):
            return True
        if client_order_id and event_client_order_id and event_client_order_id == str(client_order_id):
            return True
        return not order_id and not client_order_id

    def _result_from_user_data_event(self, event: dict):
        order = event.get("o", {}) if isinstance(event, dict) else {}
        filled_price = order.get("ap")
        filled_qty = order.get("z")
        return self._result_namespace(
            order_id=str(order.get("i", "") or ""),
            client_order_id=str(order.get("c", "") or "") or None,
            status=str(order.get("X", "") or ""),
            filled_price=float(filled_price) if filled_price not in (None, "", "0", 0, 0.0) else None,
            filled_qty=float(filled_qty) if filled_qty not in (None, "", "0", 0, 0.0) else 0.0,
        )

    async def _prepare_execution_channels(self, entries: list[tuple[object, str]]) -> None:
        await asyncio.gather(*[
            prepare(symbol)
            for exchange, symbol in entries
            for prepare in [getattr(exchange, "prepare_trading_channel", None)]
            if callable(prepare)
        ], return_exceptions=True)

    async def _ensure_prewarm_user_data(self, exchange: object) -> None:
        connect_user_data = getattr(exchange, "connect_user_data", None)
        if not callable(connect_user_data):
            return
        exchange_name = self._exchange_name(exchange) or str(id(exchange))
        callback = self._prewarm_user_data_callbacks.get(exchange_name)
        if callback is None:
            async def _noop_user_data_callback(event: dict):
                return None
            callback = _noop_user_data_callback
            self._prewarm_user_data_callbacks[exchange_name] = callback
        await connect_user_data(callback)

    async def prewarm_symbol(self, canonical_symbol: str) -> None:
        symbol = str(canonical_symbol or "").upper()
        if not symbol:
            return
        existing = self._prewarm_tasks.get(symbol)
        if existing and not existing.done():
            return

        async def _run() -> None:
            started_at = asyncio.get_running_loop().time()
            logger.info("SPREAD_EXECUTION_PREWARM_START symbol=%s", symbol)
            tasks = []
            bybit = self._exchanges.get("bybit")
            binance = self._exchanges.get("binance")
            if bybit is not None and getattr(bybit, "has_credentials", False):
                tasks.append(self._ensure_prewarm_user_data(bybit))
                prepare_trading_channel = getattr(bybit, "prepare_trading_channel", None)
                if callable(prepare_trading_channel):
                    tasks.append(prepare_trading_channel(symbol))
            if binance is not None and getattr(binance, "has_credentials", False):
                tasks.append(self._ensure_prewarm_user_data(binance))
            if not tasks:
                logger.info("SPREAD_EXECUTION_PREWARM_SKIPPED symbol=%s reason=no_credentials", symbol)
                return
            results = await asyncio.gather(*tasks, return_exceptions=True)
            errors = [repr(result) for result in results if isinstance(result, Exception)]
            logger.info(
                "SPREAD_EXECUTION_PREWARM_DONE symbol=%s elapsed_ms=%s errors=%s",
                symbol,
                self._elapsed_ms(started_at),
                len(errors),
            )
            for error in errors:
                logger.warning("SPREAD_EXECUTION_PREWARM_ERROR symbol=%s error=%s", symbol, error)

        task = asyncio.create_task(_run())
        self._prewarm_tasks[symbol] = task

    async def _attach_order_listener(self, exchange: object) -> tuple[asyncio.Queue | None, object | None, asyncio.Task | None]:
        connect_user_data = getattr(exchange, "connect_user_data", None)
        if not callable(connect_user_data):
            return None, None, None
        queue: asyncio.Queue = asyncio.Queue()

        async def _callback(event: dict):
            if str((event or {}).get("e", "")) != "ORDER_TRADE_UPDATE":
                return
            await queue.put(event)

        async def _connect_listener() -> None:
            try:
                await connect_user_data(_callback)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Spread execution user-data listener attach failed: %s", exc)

        return queue, _callback, asyncio.create_task(_connect_listener())

    async def _detach_order_listener(self, exchange: object, callback, connect_task: asyncio.Task | None = None) -> None:
        if connect_task is not None:
            if not connect_task.done():
                connect_task.cancel()
            try:
                await connect_task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass
        if callback is None:
            return
        disconnect_user_data = getattr(exchange, "disconnect_user_data", None)
        if callable(disconnect_user_data):
            await disconnect_user_data(callback)

    async def _confirm_entry_fill(
        self,
        exchange: object,
        *,
        symbol: str,
        target_quantity: float,
        initial_result,
        queue: asyncio.Queue | None,
        timeout_ms: int,
    ):
        result = self._merge_results(self._result_namespace(), initial_result)
        status = str(getattr(result, "status", "")).upper()
        if self._is_full_fill(status, getattr(result, "filled_qty", 0), target_quantity):
            return result
        if self._is_explicit_partial_status(status):
            return result
        if status in {"ERROR", "REJECTED", "CANCELED", "CANCELLED", "EXPIRED"}:
            return result

        deadline = asyncio.get_running_loop().time() + (max(0, int(timeout_ms)) / 1000.0)
        get_order_status = getattr(exchange, "get_order_status", None)
        get_symbol_exposure = getattr(exchange, "get_symbol_exposure", None)
        tolerance = max(float(target_quantity or 0) * 0.001, 1e-12)

        while asyncio.get_running_loop().time() < deadline:
            remaining_s = max(0.0, deadline - asyncio.get_running_loop().time())
            wait_s = min(self._execution_poll_interval_ms / 1000.0, remaining_s)
            if queue is not None and wait_s > 0:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=wait_s)
                except asyncio.TimeoutError:
                    event = None
                if event and self._event_matches_order(
                    event,
                    symbol=symbol,
                    order_id=getattr(result, "order_id", None),
                    client_order_id=getattr(result, "client_order_id", None),
                ):
                    result = self._merge_results(result, self._result_from_user_data_event(event))
                    status = str(getattr(result, "status", "")).upper()
                    if self._is_full_fill(status, getattr(result, "filled_qty", 0), target_quantity):
                        return result
                    if self._is_explicit_partial_status(status):
                        return result
                    if status in {"ERROR", "REJECTED", "CANCELED", "CANCELLED", "EXPIRED"}:
                        return result
            elif wait_s > 0:
                await asyncio.sleep(wait_s)

            if callable(get_order_status) and getattr(result, "order_id", None):
                order = await get_order_status(symbol, getattr(result, "order_id", None))
                result = self._merge_results(result, order)
                status = str(getattr(result, "status", "")).upper()
                if self._is_full_fill(status, getattr(result, "filled_qty", 0), target_quantity):
                    return result
                if self._is_explicit_partial_status(status):
                    return result
                if status in {"ERROR", "REJECTED", "CANCELED", "CANCELLED", "EXPIRED"}:
                    return result

            if callable(get_symbol_exposure):
                exposure = await get_symbol_exposure(symbol)
                if exposure:
                    try:
                        position_qty = abs(float(exposure.get("position_qty", 0) or 0))
                    except Exception:
                        position_qty = 0.0
                    if position_qty + tolerance >= float(target_quantity or 0) and self._open_orders_from_exposure(exposure) <= 0:
                        return self._merge_results(
                            result,
                            self._result_namespace(
                                order_id=getattr(result, "order_id", ""),
                                client_order_id=getattr(result, "client_order_id", None),
                                status="FILLED",
                                filled_price=float(exposure.get("entry_price", 0) or 0) or getattr(result, "filled_price", None),
                                filled_qty=float(target_quantity or 0),
                            ),
                        )
                    if tolerance < position_qty < float(target_quantity or 0) - tolerance:
                        return self._merge_results(
                            result,
                            self._result_namespace(
                                order_id=getattr(result, "order_id", ""),
                                client_order_id=getattr(result, "client_order_id", None),
                                status="PARTIALLY_FILLED",
                                filled_price=float(exposure.get("entry_price", 0) or 0) or getattr(result, "filled_price", None),
                                filled_qty=position_qty,
                            ),
                        )
        return result

    async def _confirm_close_fill(
        self,
        exchange: object,
        *,
        symbol: str,
        target_quantity: float,
        initial_result,
        queue: asyncio.Queue | None,
        timeout_ms: int,
    ):
        result = self._merge_results(self._result_namespace(), initial_result)
        status = str(getattr(result, "status", "")).upper()
        get_symbol_exposure = getattr(exchange, "get_symbol_exposure", None)
        tolerance = max(float(target_quantity or 0) * 0.001, 1e-12)

        async def _resolve_from_exposure():
            if not callable(get_symbol_exposure):
                return None
            exposure = await get_symbol_exposure(symbol)
            if not exposure:
                return None
            try:
                position_qty = abs(float(exposure.get("position_qty", 0) or 0))
            except Exception:
                position_qty = 0.0
            if position_qty <= tolerance and self._open_orders_from_exposure(exposure) <= 0:
                return self._merge_results(
                    result,
                    self._result_namespace(
                        order_id=getattr(result, "order_id", ""),
                        client_order_id=getattr(result, "client_order_id", None),
                        status="NO_POSITION",
                        filled_price=float(exposure.get("entry_price", 0) or 0) or getattr(result, "filled_price", None),
                        filled_qty=float(target_quantity or 0),
                    ),
                )
            closed_qty = max(0.0, float(target_quantity or 0) - position_qty)
            if tolerance < closed_qty < float(target_quantity or 0) - tolerance:
                return self._merge_results(
                    result,
                    self._result_namespace(
                        order_id=getattr(result, "order_id", ""),
                        client_order_id=getattr(result, "client_order_id", None),
                        status="PARTIALLY_FILLED",
                        filled_price=float(exposure.get("entry_price", 0) or 0) or getattr(result, "filled_price", None),
                        filled_qty=closed_qty,
                    ),
                )
            return None

        if status == "NO_POSITION":
            return result
        if self._is_full_fill(status, getattr(result, "filled_qty", 0), target_quantity):
            return result
        if self._is_partial_fill(status, getattr(result, "filled_qty", 0), target_quantity):
            resolved = await _resolve_from_exposure()
            if resolved is not None:
                return resolved
            return result
        if status in {"ERROR", "REJECTED", "CANCELED", "CANCELLED", "EXPIRED"}:
            return result

        deadline = asyncio.get_running_loop().time() + (max(0, int(timeout_ms)) / 1000.0)
        get_order_status = getattr(exchange, "get_order_status", None)

        while asyncio.get_running_loop().time() < deadline:
            remaining_s = max(0.0, deadline - asyncio.get_running_loop().time())
            wait_s = min(self._execution_poll_interval_ms / 1000.0, remaining_s)
            if queue is not None and wait_s > 0:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=wait_s)
                except asyncio.TimeoutError:
                    event = None
                if event and self._event_matches_order(
                    event,
                    symbol=symbol,
                    order_id=getattr(result, "order_id", None),
                    client_order_id=getattr(result, "client_order_id", None),
                ):
                    result = self._merge_results(result, self._result_from_user_data_event(event))
                    status = str(getattr(result, "status", "")).upper()
                    if status == "NO_POSITION":
                        return result
                    if self._is_full_fill(status, getattr(result, "filled_qty", 0), target_quantity):
                        return result
                    if self._is_partial_fill(status, getattr(result, "filled_qty", 0), target_quantity):
                        resolved = await _resolve_from_exposure()
                        if resolved is not None:
                            return resolved
                        return result
                    if status in {"ERROR", "REJECTED", "CANCELED", "CANCELLED", "EXPIRED"}:
                        return result
            elif wait_s > 0:
                await asyncio.sleep(wait_s)

            if callable(get_order_status) and getattr(result, "order_id", None):
                order = await get_order_status(symbol, getattr(result, "order_id", None))
                result = self._merge_results(result, order)
                status = str(getattr(result, "status", "")).upper()
                if status == "NO_POSITION":
                    return result
                if self._is_full_fill(status, getattr(result, "filled_qty", 0), target_quantity):
                    return result
                if self._is_partial_fill(status, getattr(result, "filled_qty", 0), target_quantity):
                    resolved = await _resolve_from_exposure()
                    if resolved is not None:
                        return resolved
                    return result
                if status in {"ERROR", "REJECTED", "CANCELED", "CANCELLED", "EXPIRED"}:
                    return result

            if callable(get_symbol_exposure):
                exposure = await get_symbol_exposure(symbol)
                if exposure:
                    try:
                        position_qty = abs(float(exposure.get("position_qty", 0) or 0))
                    except Exception:
                        position_qty = 0.0
                    if position_qty <= tolerance and self._open_orders_from_exposure(exposure) <= 0:
                        return self._merge_results(
                            result,
                            self._result_namespace(
                                order_id=getattr(result, "order_id", ""),
                                client_order_id=getattr(result, "client_order_id", None),
                                status="NO_POSITION",
                                filled_price=float(exposure.get("entry_price", 0) or 0) or getattr(result, "filled_price", None),
                                filled_qty=float(target_quantity or 0),
                            ),
                        )
                    closed_qty = max(0.0, float(target_quantity or 0) - position_qty)
                    if tolerance < closed_qty < float(target_quantity or 0) - tolerance:
                        return self._merge_results(
                            result,
                            self._result_namespace(
                                order_id=getattr(result, "order_id", ""),
                                client_order_id=getattr(result, "client_order_id", None),
                                status="PARTIALLY_FILLED",
                                filled_price=float(exposure.get("entry_price", 0) or 0) or getattr(result, "filled_price", None),
                                filled_qty=closed_qty,
                            ),
                        )
        return result

    @staticmethod
    def _entry_leg_status(order_status: str, filled_qty: float, target_qty: float) -> str:
        status = str(order_status or "").upper()
        if SpreadExecutionService._is_full_fill(status, filled_qty, target_qty):
            return "OPEN"
        if SpreadExecutionService._is_partial_fill(status, filled_qty, target_qty):
            return "PARTIAL_OPEN"
        if status in {"ERROR", "CANCELED", "CANCELLED", "REJECTED", "EXPIRED"}:
            return "ERROR"
        return "OPENING"

    @staticmethod
    def _close_leg_status(order_status: str, filled_qty: float, target_qty: float) -> str:
        status = str(order_status or "").upper()
        if status == "NO_POSITION":
            return "CLOSED"
        if SpreadExecutionService._is_full_fill(status, filled_qty, target_qty):
            return "CLOSED"
        if SpreadExecutionService._is_partial_fill(status, filled_qty, target_qty):
            return "CLOSING"
        if status in {"NEW", "PENDING", "OPEN", "ACCEPTED"}:
            return "CLOSING"
        if status in {"ERROR", "CANCELED", "CANCELLED", "REJECTED", "EXPIRED"}:
            return "ERROR"
        return "ERROR"

    @staticmethod
    def _require_positive(value: float, message: str) -> None:
        if float(value or 0) <= 0:
            raise ValueError(message)

    @staticmethod
    def _snap_down(value: float, step: float | None) -> float:
        safe_value = float(value or 0)
        safe_step = float(step or 0)
        if safe_value <= 0 or safe_step <= 0:
            return safe_value
        snapped = (
            Decimal(str(safe_value)) / Decimal(str(safe_step))
        ).to_integral_value(rounding=ROUND_DOWN) * Decimal(str(safe_step))
        return float(snapped)

    async def _normalize_leg_inputs(
        self,
        exchange: object,
        symbol: str,
        limit_price: float,
        quantity: float,
        *,
        require_price: bool = True,
    ) -> tuple[float, float]:
        get_exchange_info = getattr(exchange, "get_exchange_info", None)
        if not callable(get_exchange_info):
            return float(limit_price), float(quantity)
        info = await get_exchange_info(symbol)
        if not info:
            return float(limit_price), float(quantity)

        normalized_price = self._snap_down(limit_price, info.get("tick_size"))
        normalized_quantity = self._snap_down(quantity, info.get("step_size"))
        min_qty = float(info.get("min_qty", 0) or 0)

        if require_price:
            self._require_positive(normalized_price, f"Spread execution produced invalid limit price for {symbol}")
        self._require_positive(normalized_quantity, f"Spread execution produced invalid quantity for {symbol}")
        if min_qty > 0 and normalized_quantity < min_qty:
            raise ValueError(f"Spread execution quantity is below minimum for {symbol}: {normalized_quantity} < {min_qty}")
        return normalized_price, normalized_quantity

    async def _place_entry_order(
        self,
        exchange: object,
        *,
        symbol: str,
        side: str,
        entry_order_type: str,
        limit_price: float,
        quantity: float,
    ):
        if entry_order_type == "LIMIT":
            return await exchange.place_limit_order(symbol, side, limit_price, quantity)
        place_market_order = getattr(exchange, "place_market_order", None)
        if not callable(place_market_order):
            raise ValueError(f"Spread execution market entry is unavailable on {getattr(exchange, 'name', 'exchange')}:{symbol}")
        return await place_market_order(symbol, side, quantity, reduce_only=False)

    async def _submit_market_close(self, exchange: object, *, symbol: str, side: str, quantity: float):
        place_market_order = getattr(exchange, "place_market_order", None)
        if callable(place_market_order):
            return await place_market_order(symbol, side, quantity, reduce_only=True)
        return await exchange.market_close(symbol, side, quantity)

    def _apply_close_result(self, leg: SpreadPositionLeg, close_result) -> None:
        close_status = str(getattr(close_result, "status", "")).upper()
        target_qty = float(leg.entry_filled_quantity or leg.target_quantity or 0)
        leg.close_order_id = getattr(close_result, "order_id", None) or leg.close_order_id
        close_filled_qty = getattr(close_result, "filled_qty", None)
        if close_filled_qty not in (None, "", 0, 0.0):
            leg.close_filled_quantity = float(close_filled_qty)
        elif close_status == "NO_POSITION":
            leg.close_filled_quantity = target_qty
        close_filled_price = getattr(close_result, "filled_price", None)
        if close_filled_price not in (None, "", 0, 0.0):
            leg.close_average_price = float(close_filled_price)
        leg.status = self._close_leg_status(close_status, float(getattr(close_result, "filled_qty", 0) or 0), target_qty)

    async def _reconcile_position(self, position: SpreadPosition, *, status: str | None = None) -> SpreadPosition:
        total_realized = 0.0
        total_fees = 0.0
        start_time_ms = int(position.opened_at.timestamp() * 1000)
        for leg in position.legs:
            realized, fees = self._sum_income(
                await self._exchanges[leg.exchange].get_income_history(leg.symbol, start_time_ms=start_time_ms)
            )
            if realized == 0.0 and leg.close_average_price is not None:
                realized = self._compute_leg_price_pnl(leg, leg.close_average_price)
            leg.realized_pnl = realized
            leg.total_fees = fees
            total_realized += realized
            total_fees += fees
        if status is not None:
            position.status = status
        if status in {"CLOSED", "ERROR"}:
            position.closed_at = self._now()
        position.realized_pnl = total_realized
        position.total_fees = total_fees
        position.net_pnl = total_realized - total_fees
        await self._repository.upsert_spread_position(position)
        return position

    async def _flatten_entry_imbalance(self, position: SpreadPosition) -> SpreadPosition:
        for leg in position.legs:
            if leg.status not in {"OPEN", "PARTIAL_OPEN"} or float(leg.entry_filled_quantity or 0) <= 0:
                continue
            original_status = leg.status
            close_result = await self._submit_market_close(
                self._exchanges[leg.exchange],
                symbol=leg.symbol,
                side=self._close_side(leg.side),
                quantity=abs(float(leg.entry_filled_quantity or 0)),
            )
            leg.close_order_id = getattr(close_result, "order_id", None)
            leg.close_filled_quantity = float(getattr(close_result, "filled_qty", 0) or 0)
            leg.close_average_price = float(getattr(close_result, "filled_price", 0) or 0)
            leg.status = "CLOSED" if original_status == "OPEN" else "ERROR"
        return await self._reconcile_position(position, status="ERROR")

    async def _refresh_opening_position(self, position: SpreadPosition) -> SpreadPosition:
        if position.status != "OPENING":
            return position

        changed = False
        for leg in position.legs:
            if leg.status != "OPENING" or not leg.entry_order_id:
                continue
            exchange = self._exchanges.get(leg.exchange)
            get_order_status = getattr(exchange, "get_order_status", None)
            if not callable(get_order_status):
                continue
            order = await get_order_status(leg.symbol, leg.entry_order_id)
            if order is None:
                continue
            next_status = self._entry_leg_status(
                getattr(order, "status", ""),
                getattr(order, "filled_qty", 0),
                leg.target_quantity,
            )
            next_filled_qty = float(getattr(order, "filled_qty", 0) or 0)
            next_filled_price = getattr(order, "filled_price", None)
            if next_status != leg.status:
                leg.status = next_status
                changed = True
            if next_filled_qty != float(leg.entry_filled_quantity or 0):
                leg.entry_filled_quantity = next_filled_qty
                changed = True
            if next_filled_price not in (None, 0, 0.0, ""):
                next_avg_price = float(next_filled_price)
                if next_avg_price != float(leg.entry_average_price or 0):
                    leg.entry_average_price = next_avg_price
                    changed = True

        if all(leg.status == "OPEN" for leg in position.legs):
            position.status = "OPEN"
            changed = True
        elif any(leg.status in {"OPEN", "PARTIAL_OPEN"} for leg in position.legs) and any(
            leg.status not in {"OPEN", "PARTIAL_OPEN"} for leg in position.legs
        ):
            return await self._flatten_entry_imbalance(position)
        elif any(leg.status == "ERROR" for leg in position.legs):
            position.status = "ERROR"
            return await self._reconcile_position(position, status="ERROR")

        if changed:
            await self._repository.upsert_spread_position(position)
        return position

    async def _refresh_closing_position(self, position: SpreadPosition) -> SpreadPosition:
        if position.status not in {"CLOSING", "CLOSE_FAILED"}:
            return position

        changed = False
        for leg in position.legs:
            if leg.status == "ERROR" and self._remaining_close_quantity(leg) <= 0:
                leg.status = "CLOSED"
                changed = True
                continue
            if leg.status not in {"CLOSING", "ERROR"} or not leg.close_order_id:
                continue
            exchange = self._exchanges.get(leg.exchange)
            get_order_status = getattr(exchange, "get_order_status", None)
            if not callable(get_order_status):
                continue
            order = await get_order_status(leg.symbol, leg.close_order_id)
            if order is None:
                exposure = None
            else:
                before = (
                    leg.status,
                    float(leg.close_filled_quantity or 0),
                    float(leg.close_average_price or 0),
                    leg.close_order_id,
                )
                self._apply_close_result(leg, order)
                after = (
                    leg.status,
                    float(leg.close_filled_quantity or 0),
                    float(leg.close_average_price or 0),
                    leg.close_order_id,
                )
                if after != before:
                    changed = True
                if leg.status == "CLOSED":
                    continue
                exposure = None

            get_symbol_exposure = getattr(exchange, "get_symbol_exposure", None)
            if not callable(get_symbol_exposure):
                continue
            exposure = await get_symbol_exposure(leg.symbol)
            if not exposure:
                continue
            try:
                position_qty = abs(float(exposure.get("position_qty", 0) or 0))
            except Exception:
                position_qty = 0.0
            try:
                open_orders = self._open_orders_from_exposure(exposure)
            except Exception:
                open_orders = 0
            if position_qty <= 0 and open_orders <= 0:
                if leg.status != "CLOSED":
                    leg.status = "CLOSED"
                    leg.close_filled_quantity = float(leg.entry_filled_quantity or leg.target_quantity or 0)
                    if not leg.close_average_price:
                        leg.close_average_price = float(exposure.get("entry_price", 0) or 0) or leg.entry_average_price
                    changed = True

        if all(leg.status == "CLOSED" for leg in position.legs):
            return await self._reconcile_position(position, status="CLOSED")

        next_status = "CLOSE_FAILED" if any(leg.status == "ERROR" for leg in position.legs) else "CLOSING"
        if position.status != next_status:
            position.status = next_status
            position.closed_at = None
            changed = True

        if changed:
            await self._repository.upsert_spread_position(position)
        return position

    async def open_position(self, payload: dict) -> dict:
        trace_id = self._resolve_trace_id(payload, "spread-open")
        client_clicked_at_ms = self._coerce_optional_int((payload or {}).get("client_clicked_at_ms"))
        started_at = asyncio.get_running_loop().time()
        legs_payload = payload.get("legs", {}) or {}
        entry_order_type = self._entry_order_type(payload)
        canonical_symbol = str(payload.get("canonical_symbol", "")).upper()
        if not canonical_symbol:
            raise ValueError("Spread execution requires canonical symbol")
        entry_notional_usdt = float(payload.get("entry_notional_usdt", 0) or 0)
        self._require_positive(entry_notional_usdt, "Spread execution requires positive notional")

        long_exchange_name = str(legs_payload.get("long_exchange", "")).lower()
        short_exchange_name = str(legs_payload.get("short_exchange", "")).lower()
        long_exchange = self._exchanges.get(long_exchange_name)
        short_exchange = self._exchanges.get(short_exchange_name)
        if long_exchange is None or short_exchange is None:
            raise ValueError("Spread execution exchange is unavailable")
        if not getattr(long_exchange, "has_credentials", False) or not getattr(short_exchange, "has_credentials", False):
            raise ValueError("Spread execution requires API keys on both exchanges")

        position_id = str(uuid.uuid4())
        now = self._now()
        leverage = int(legs_payload.get("leverage", 1) or 1)
        long_symbol = str(legs_payload.get("long_symbol", "")).upper()
        short_symbol = str(legs_payload.get("short_symbol", "")).upper()
        long_qty = float(legs_payload.get("long_quantity", 0) or 0)
        short_qty = float(legs_payload.get("short_quantity", 0) or 0)
        long_limit_price = float(legs_payload.get("long_limit_price", 0) or 0)
        short_limit_price = float(legs_payload.get("short_limit_price", 0) or 0)
        logger.info(
            "SPREAD_EXECUTION_OPEN_START trace_id=%s canonical_symbol=%s direction=%s order_type=%s client_clicked_at_ms=%s client_to_service_ms=%s",
            trace_id,
            canonical_symbol,
            str(payload.get("direction", "") or ""),
            entry_order_type,
            client_clicked_at_ms,
            self._client_latency_ms(client_clicked_at_ms),
        )
        if leverage < 1:
            raise ValueError("Spread execution requires leverage >= 1")
        if not long_symbol or not short_symbol:
            raise ValueError("Spread execution requires symbols on both legs")
        self._require_positive(long_qty, "Spread execution requires positive quantities on both legs")
        self._require_positive(short_qty, "Spread execution requires positive quantities on both legs")
        if entry_order_type == "LIMIT":
            self._require_positive(long_limit_price, "Spread execution requires positive limit prices on both legs")
            self._require_positive(short_limit_price, "Spread execution requires positive limit prices on both legs")

        (long_limit_price, long_qty), (short_limit_price, short_qty) = await asyncio.gather(
            self._normalize_leg_inputs(
                long_exchange,
                long_symbol,
                long_limit_price,
                long_qty,
                require_price=entry_order_type == "LIMIT",
            ),
            self._normalize_leg_inputs(
                short_exchange,
                short_symbol,
                short_limit_price,
                short_qty,
                require_price=entry_order_type == "LIMIT",
            ),
        )

        await asyncio.gather(
            long_exchange.set_margin_type(long_symbol, "CROSSED"),
            short_exchange.set_margin_type(short_symbol, "CROSSED"),
        )
        leverage_results = await asyncio.gather(
            long_exchange.set_leverage(long_symbol, leverage),
            short_exchange.set_leverage(short_symbol, leverage),
        )
        if not leverage_results[0]:
            raise ValueError(f"Spread execution leverage {leverage}x is not available on {long_exchange_name}:{long_symbol}")
        if not leverage_results[1]:
            raise ValueError(f"Spread execution leverage {leverage}x is not available on {short_exchange_name}:{short_symbol}")

        if entry_order_type == "MARKET":
            return await self._open_market_position(
                position_id=position_id,
                now=now,
                payload=payload,
                trace_id=trace_id,
                client_clicked_at_ms=client_clicked_at_ms,
                long_exchange=long_exchange,
                short_exchange=short_exchange,
                long_exchange_name=long_exchange_name,
                short_exchange_name=short_exchange_name,
                long_symbol=long_symbol,
                short_symbol=short_symbol,
                long_qty=long_qty,
                short_qty=short_qty,
                leverage=leverage,
            )

        logger.info(
            "SPREAD_EXECUTION_ENTRY_SUBMIT_START trace_id=%s leg=LONG exchange=%s symbol=%s side=BUY quantity=%s order_type=%s",
            trace_id,
            long_exchange_name,
            long_symbol,
            long_qty,
            entry_order_type,
        )
        logger.info(
            "SPREAD_EXECUTION_ENTRY_SUBMIT_START trace_id=%s leg=SHORT exchange=%s symbol=%s side=SELL quantity=%s order_type=%s",
            trace_id,
            short_exchange_name,
            short_symbol,
            short_qty,
            entry_order_type,
        )
        submit_started_at = asyncio.get_running_loop().time()
        long_order, short_order = await asyncio.gather(
            self._place_entry_order(
                long_exchange,
                symbol=long_symbol,
                side="BUY",
                entry_order_type=entry_order_type,
                limit_price=long_limit_price,
                quantity=long_qty,
            ),
            self._place_entry_order(
                short_exchange,
                symbol=short_symbol,
                side="SELL",
                entry_order_type=entry_order_type,
                limit_price=short_limit_price,
                quantity=short_qty,
            ),
        )
        submit_elapsed_ms = self._elapsed_ms(submit_started_at)
        self._log_order_result(
            "SPREAD_EXECUTION_ENTRY_SUBMIT_RESULT",
            trace_id=trace_id,
            leg_role="LONG",
            exchange_name=long_exchange_name,
            symbol=long_symbol,
            result=long_order,
            elapsed_ms=submit_elapsed_ms,
        )
        self._log_order_result(
            "SPREAD_EXECUTION_ENTRY_SUBMIT_RESULT",
            trace_id=trace_id,
            leg_role="SHORT",
            exchange_name=short_exchange_name,
            symbol=short_symbol,
            result=short_order,
            elapsed_ms=submit_elapsed_ms,
        )

        long_leg = SpreadPositionLeg(
            position_id=position_id,
            leg_role="LONG",
            exchange=long_exchange_name,
            symbol=long_symbol,
            side="BUY",
            leverage=leverage,
            target_quantity=long_qty,
            entry_limit_price=long_limit_price,
            entry_order_id=getattr(long_order, "order_id", None),
            entry_filled_quantity=float(getattr(long_order, "filled_qty", 0) or 0),
            entry_average_price=float(getattr(long_order, "filled_price", 0) or long_limit_price),
            status=self._entry_leg_status(getattr(long_order, "status", ""), getattr(long_order, "filled_qty", 0), long_qty),
        )
        short_leg = SpreadPositionLeg(
            position_id=position_id,
            leg_role="SHORT",
            exchange=short_exchange_name,
            symbol=short_symbol,
            side="SELL",
            leverage=leverage,
            target_quantity=short_qty,
            entry_limit_price=short_limit_price,
            entry_order_id=getattr(short_order, "order_id", None),
            entry_filled_quantity=float(getattr(short_order, "filled_qty", 0) or 0),
            entry_average_price=float(getattr(short_order, "filled_price", 0) or short_limit_price),
            status=self._entry_leg_status(getattr(short_order, "status", ""), getattr(short_order, "filled_qty", 0), short_qty),
        )
        position = SpreadPosition(
            id=position_id,
            canonical_symbol=canonical_symbol,
            direction=str(payload.get("direction", "")),
            status="OPEN" if long_leg.status == "OPEN" and short_leg.status == "OPEN" else "OPENING",
            opened_at=now,
            entry_notional_usdt=entry_notional_usdt,
            entry_spread_pct=self._entry_spread_pct(long_limit_price, short_limit_price),
            legs=[long_leg, short_leg],
        )
        if position.status == "OPEN":
            await self._repository.upsert_spread_position(position)
            snapshot = await self._build_snapshot(position)
            logger.info(
                "SPREAD_EXECUTION_OPEN_FINAL trace_id=%s position_id=%s status=%s elapsed_ms=%s",
                trace_id,
                position.id,
                snapshot.get("status"),
                self._elapsed_ms(started_at),
            )
            return self._attach_trace_metadata(snapshot, trace_id=trace_id, client_clicked_at_ms=client_clicked_at_ms)
        if any(leg.status in {"OPEN", "PARTIAL_OPEN"} for leg in position.legs):
            position = await self._flatten_entry_imbalance(position)
            snapshot = await self._build_snapshot(position)
            logger.info(
                "SPREAD_EXECUTION_OPEN_FINAL trace_id=%s position_id=%s status=%s elapsed_ms=%s",
                trace_id,
                position.id,
                snapshot.get("status"),
                self._elapsed_ms(started_at),
            )
            return self._attach_trace_metadata(snapshot, trace_id=trace_id, client_clicked_at_ms=client_clicked_at_ms)
        if any(leg.status == "ERROR" for leg in position.legs):
            position = await self._reconcile_position(position, status="ERROR")
            snapshot = await self._build_snapshot(position)
            logger.info(
                "SPREAD_EXECUTION_OPEN_FINAL trace_id=%s position_id=%s status=%s elapsed_ms=%s",
                trace_id,
                position.id,
                snapshot.get("status"),
                self._elapsed_ms(started_at),
            )
            return self._attach_trace_metadata(snapshot, trace_id=trace_id, client_clicked_at_ms=client_clicked_at_ms)
        await self._repository.upsert_spread_position(position)
        snapshot = await self._build_snapshot(position)
        logger.info(
            "SPREAD_EXECUTION_OPEN_FINAL trace_id=%s position_id=%s status=%s elapsed_ms=%s",
            trace_id,
            position.id,
            snapshot.get("status"),
            self._elapsed_ms(started_at),
        )
        return self._attach_trace_metadata(snapshot, trace_id=trace_id, client_clicked_at_ms=client_clicked_at_ms)

    async def _open_market_position(
        self,
        *,
        position_id: str,
        now: datetime,
        payload: dict,
        trace_id: str,
        client_clicked_at_ms: int | None,
        long_exchange: object,
        short_exchange: object,
        long_exchange_name: str,
        short_exchange_name: str,
        long_symbol: str,
        short_symbol: str,
        long_qty: float,
        short_qty: float,
        leverage: int,
    ) -> dict:
        operation_started_at = asyncio.get_running_loop().time()
        long_queue, long_callback, long_listener_task = await self._attach_order_listener(long_exchange)
        short_queue, short_callback, short_listener_task = await self._attach_order_listener(short_exchange)
        try:
            logger.info(
                "SPREAD_EXECUTION_ENTRY_SUBMIT_START trace_id=%s leg=LONG exchange=%s symbol=%s side=BUY quantity=%s order_type=MARKET",
                trace_id,
                long_exchange_name,
                long_symbol,
                long_qty,
            )
            logger.info(
                "SPREAD_EXECUTION_ENTRY_SUBMIT_START trace_id=%s leg=SHORT exchange=%s symbol=%s side=SELL quantity=%s order_type=MARKET",
                trace_id,
                short_exchange_name,
                short_symbol,
                short_qty,
            )
            submit_started_at = asyncio.get_running_loop().time()
            long_order, short_order = await asyncio.gather(
                self._place_entry_order(
                    long_exchange,
                    symbol=long_symbol,
                    side="BUY",
                    entry_order_type="MARKET",
                    limit_price=0.0,
                    quantity=long_qty,
                ),
                self._place_entry_order(
                    short_exchange,
                    symbol=short_symbol,
                    side="SELL",
                    entry_order_type="MARKET",
                    limit_price=0.0,
                    quantity=short_qty,
                ),
            )
            submit_elapsed_ms = self._elapsed_ms(submit_started_at)
            self._log_order_result(
                "SPREAD_EXECUTION_ENTRY_SUBMIT_RESULT",
                trace_id=trace_id,
                leg_role="LONG",
                exchange_name=long_exchange_name,
                symbol=long_symbol,
                result=long_order,
                elapsed_ms=submit_elapsed_ms,
            )
            self._log_order_result(
                "SPREAD_EXECUTION_ENTRY_SUBMIT_RESULT",
                trace_id=trace_id,
                leg_role="SHORT",
                exchange_name=short_exchange_name,
                symbol=short_symbol,
                result=short_order,
                elapsed_ms=submit_elapsed_ms,
            )
            remaining_ms = self._entry_sync_window_ms
            confirm_started_at = asyncio.get_running_loop().time()
            long_order, short_order = await asyncio.gather(
                self._confirm_entry_fill(
                    long_exchange,
                    symbol=long_symbol,
                    target_quantity=long_qty,
                    initial_result=long_order,
                    queue=long_queue,
                    timeout_ms=remaining_ms,
                ),
                self._confirm_entry_fill(
                    short_exchange,
                    symbol=short_symbol,
                    target_quantity=short_qty,
                    initial_result=short_order,
                    queue=short_queue,
                    timeout_ms=remaining_ms,
                ),
            )
            confirm_elapsed_ms = self._elapsed_ms(confirm_started_at)
            self._log_order_result(
                "SPREAD_EXECUTION_ENTRY_CONFIRM_RESULT",
                trace_id=trace_id,
                leg_role="LONG",
                exchange_name=long_exchange_name,
                symbol=long_symbol,
                result=long_order,
                elapsed_ms=confirm_elapsed_ms,
            )
            self._log_order_result(
                "SPREAD_EXECUTION_ENTRY_CONFIRM_RESULT",
                trace_id=trace_id,
                leg_role="SHORT",
                exchange_name=short_exchange_name,
                symbol=short_symbol,
                result=short_order,
                elapsed_ms=confirm_elapsed_ms,
            )
        finally:
            await asyncio.gather(
                self._detach_order_listener(long_exchange, long_callback, long_listener_task),
                self._detach_order_listener(short_exchange, short_callback, short_listener_task),
                return_exceptions=True,
            )

        long_status = self._entry_leg_status(getattr(long_order, "status", ""), getattr(long_order, "filled_qty", 0), long_qty)
        short_status = self._entry_leg_status(getattr(short_order, "status", ""), getattr(short_order, "filled_qty", 0), short_qty)
        long_avg_price = getattr(long_order, "filled_price", None)
        short_avg_price = getattr(short_order, "filled_price", None)
        long_leg = SpreadPositionLeg(
            position_id=position_id,
            leg_role="LONG",
            exchange=long_exchange_name,
            symbol=long_symbol,
            side="BUY",
            leverage=leverage,
            target_quantity=long_qty,
            entry_limit_price=None,
            entry_order_id=getattr(long_order, "order_id", None),
            entry_filled_quantity=float(getattr(long_order, "filled_qty", 0) or 0),
            entry_average_price=float(long_avg_price) if long_avg_price not in (None, "", 0, 0.0) else None,
            status=long_status,
        )
        short_leg = SpreadPositionLeg(
            position_id=position_id,
            leg_role="SHORT",
            exchange=short_exchange_name,
            symbol=short_symbol,
            side="SELL",
            leverage=leverage,
            target_quantity=short_qty,
            entry_limit_price=None,
            entry_order_id=getattr(short_order, "order_id", None),
            entry_filled_quantity=float(getattr(short_order, "filled_qty", 0) or 0),
            entry_average_price=float(short_avg_price) if short_avg_price not in (None, "", 0, 0.0) else None,
            status=short_status,
        )
        position = SpreadPosition(
            id=position_id,
            canonical_symbol=str(payload.get("canonical_symbol", "")).upper(),
            direction=str(payload.get("direction", "")),
            status="OPEN" if long_leg.status == "OPEN" and short_leg.status == "OPEN" else "OPENING",
            opened_at=now,
            entry_notional_usdt=float(payload.get("entry_notional_usdt", 0) or 0),
            entry_spread_pct=self._entry_spread_pct(
                long_leg.entry_average_price or 0.0,
                short_leg.entry_average_price or 0.0,
            ),
            legs=[long_leg, short_leg],
        )
        if position.status == "OPEN":
            await self._repository.upsert_spread_position(position)
            snapshot = await self._build_snapshot(position)
            logger.info(
                "SPREAD_EXECUTION_OPEN_FINAL trace_id=%s position_id=%s status=%s elapsed_ms=%s",
                trace_id,
                position.id,
                snapshot.get("status"),
                self._elapsed_ms(operation_started_at),
            )
            return self._attach_trace_metadata(snapshot, trace_id=trace_id, client_clicked_at_ms=client_clicked_at_ms)

        position = await self._flatten_entry_imbalance(position)
        snapshot = await self._build_snapshot(position)
        logger.info(
            "SPREAD_EXECUTION_OPEN_FINAL trace_id=%s position_id=%s status=%s elapsed_ms=%s",
            trace_id,
            position.id,
            snapshot.get("status"),
            self._elapsed_ms(operation_started_at),
        )
        return self._attach_trace_metadata(snapshot, trace_id=trace_id, client_clicked_at_ms=client_clicked_at_ms)

    async def _build_snapshot(self, position: SpreadPosition) -> dict:
        gross_unrealized_pnl = 0.0
        legs_payload = []
        for leg in position.legs:
            exchange = self._exchanges.get(leg.exchange)
            mark_price = None
            if exchange is not None:
                mark_price = await exchange.get_mark_price(leg.symbol)
            qty = float(self._remaining_close_quantity(leg))
            entry_price = float(leg.entry_average_price or leg.entry_limit_price or 0)
            leg_unrealized = 0.0
            if mark_price is not None and entry_price > 0 and qty > 0 and position.status not in {"CLOSED", "ERROR"}:
                if leg.leg_role == "LONG":
                    leg_unrealized = (float(mark_price) - entry_price) * qty
                else:
                    leg_unrealized = (entry_price - float(mark_price)) * qty
            gross_unrealized_pnl += leg_unrealized
            leg_payload = leg.to_dict()
            leg_payload["mark_price"] = mark_price
            leg_payload["gross_unrealized_pnl"] = round(leg_unrealized, 10)
            legs_payload.append(leg_payload)

        payload = position.to_dict()
        payload["legs"] = legs_payload
        payload["gross_unrealized_pnl"] = round(gross_unrealized_pnl, 10)
        payload["net_pnl"] = round(
            position.net_pnl if position.status in {"CLOSED", "ERROR"} else position.realized_pnl + gross_unrealized_pnl - position.total_fees,
            10,
        )
        return payload

    async def get_active_positions(self) -> list[dict]:
        positions = await self._repository.get_active_spread_positions()
        snapshots = []
        for position in positions:
            refreshed = await self._refresh_opening_position(position)
            refreshed = await self._refresh_closing_position(refreshed)
            if refreshed.status in {"CLOSED", "ERROR"}:
                continue
            snapshots.append(await self._build_snapshot(refreshed))
        return snapshots

    async def close_position(
        self,
        position_id: str,
        *,
        trace_id: str | None = None,
        client_clicked_at_ms: int | None = None,
    ) -> dict:
        resolved_trace_id = str(trace_id or "").strip() or self._resolve_trace_id({"client_trace_id": trace_id}, "spread-close")
        operation_started_at = asyncio.get_running_loop().time()
        position = await self._repository.get_spread_position(position_id)
        if position is None:
            raise ValueError(f"Unknown spread position: {position_id}")
        logger.info(
            "SPREAD_EXECUTION_CLOSE_START trace_id=%s position_id=%s canonical_symbol=%s client_clicked_at_ms=%s client_to_service_ms=%s",
            resolved_trace_id,
            position_id,
            position.canonical_symbol,
            client_clicked_at_ms,
            self._client_latency_ms(client_clicked_at_ms),
        )

        listeners = await asyncio.gather(*[
            self._attach_order_listener(self._exchanges[leg.exchange])
            for leg in position.legs
        ])
        try:
            submit_started_at = asyncio.get_running_loop().time()
            for leg in position.legs:
                logger.info(
                    "SPREAD_EXECUTION_CLOSE_SUBMIT_START trace_id=%s leg=%s exchange=%s symbol=%s side=%s quantity=%s",
                    resolved_trace_id,
                    leg.leg_role,
                    leg.exchange,
                    leg.symbol,
                    self._close_side(leg.side),
                    abs(float(leg.entry_filled_quantity or leg.target_quantity or 0)),
                )
            close_results = await asyncio.gather(*[
                self._submit_market_close(
                    self._exchanges[leg.exchange],
                    symbol=leg.symbol,
                    side=self._close_side(leg.side),
                    quantity=abs(float(leg.entry_filled_quantity or leg.target_quantity or 0)),
                )
                for leg in position.legs
            ])
            submit_elapsed_ms = self._elapsed_ms(submit_started_at)
            for leg, close_result in zip(position.legs, close_results):
                self._log_order_result(
                    "SPREAD_EXECUTION_CLOSE_SUBMIT_RESULT",
                    trace_id=resolved_trace_id,
                    leg_role=leg.leg_role,
                    exchange_name=leg.exchange,
                    symbol=leg.symbol,
                    result=close_result,
                    elapsed_ms=submit_elapsed_ms,
                )
            remaining_ms = self._entry_sync_window_ms
            confirm_started_at = asyncio.get_running_loop().time()
            close_results = await asyncio.gather(*[
                self._confirm_close_fill(
                    self._exchanges[leg.exchange],
                    symbol=leg.symbol,
                    target_quantity=abs(float(leg.entry_filled_quantity or leg.target_quantity or 0)),
                    initial_result=close_result,
                    queue=listeners[index][0],
                    timeout_ms=remaining_ms,
                )
                for index, (leg, close_result) in enumerate(zip(position.legs, close_results))
            ])
            confirm_elapsed_ms = self._elapsed_ms(confirm_started_at)
            for leg, close_result in zip(position.legs, close_results):
                self._log_order_result(
                    "SPREAD_EXECUTION_CLOSE_CONFIRM_RESULT",
                    trace_id=resolved_trace_id,
                    leg_role=leg.leg_role,
                    exchange_name=leg.exchange,
                    symbol=leg.symbol,
                    result=close_result,
                    elapsed_ms=confirm_elapsed_ms,
                )
        finally:
            await asyncio.gather(*[
                self._detach_order_listener(
                    self._exchanges[leg.exchange],
                    listeners[index][1],
                    listeners[index][2],
                )
                for index, leg in enumerate(position.legs)
            ], return_exceptions=True)

        for leg, close_result in zip(position.legs, close_results):
            self._apply_close_result(leg, close_result)

        if all(leg.status == "CLOSED" for leg in position.legs):
            position = await self._reconcile_position(position, status="CLOSED")
        elif any(leg.status == "ERROR" for leg in position.legs):
            position.status = "CLOSE_FAILED"
            position.closed_at = None
            position = await self._reconcile_position(position)
        else:
            position.status = "CLOSING"
            position.closed_at = None
            await self._repository.upsert_spread_position(position)
        snapshot = await self._build_snapshot(position)
        logger.info(
            "SPREAD_EXECUTION_CLOSE_FINAL trace_id=%s position_id=%s status=%s elapsed_ms=%s",
            resolved_trace_id,
            position.id,
            snapshot.get("status"),
            self._elapsed_ms(operation_started_at),
        )
        return self._attach_trace_metadata(snapshot, trace_id=resolved_trace_id, client_clicked_at_ms=client_clicked_at_ms)

    async def recover_position(self, position_id: str) -> dict:
        position = await self._repository.get_spread_position(position_id)
        if position is None:
            raise ValueError(f"Unknown spread position: {position_id}")
        if position.status == "CLOSING":
            position = await self._refresh_closing_position(position)
        if position.status != "CLOSE_FAILED":
            return await self._build_snapshot(position)

        for leg in position.legs:
            if leg.status != "ERROR":
                continue
            remaining_qty = self._remaining_close_quantity(leg)
            if remaining_qty <= 0:
                leg.status = "CLOSED"
                continue
            close_result = await self._submit_market_close(
                self._exchanges[leg.exchange],
                symbol=leg.symbol,
                side=self._close_side(leg.side),
                quantity=remaining_qty,
            )
            self._apply_close_result(leg, close_result)
            if leg.status == "CLOSED" and not leg.close_average_price:
                leg.close_average_price = leg.close_average_price or leg.entry_average_price

        if all(leg.status == "CLOSED" for leg in position.legs):
            position = await self._reconcile_position(position, status="CLOSED")
        elif any(leg.status == "ERROR" for leg in position.legs):
            position.status = "CLOSE_FAILED"
            position.closed_at = None
            position = await self._reconcile_position(position)
        else:
            position.status = "CLOSING"
            position.closed_at = None
            await self._repository.upsert_spread_position(position)
        return await self._build_snapshot(position)

    async def get_position_history(self, limit: int = 50) -> list[dict]:
        positions = await self._repository.get_spread_position_history(limit=limit)
        return [await self._build_snapshot(position) for position in positions]
