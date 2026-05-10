"""Selected-symbol live WS bridge for spread scanner phase 2."""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from typing import Any, Awaitable, Callable

from core.spread_metrics import (
    calculate_executable_spread_long_binance_short_bybit_pct,
    calculate_executable_spread_long_bybit_short_binance_pct,
    calculate_raw_spread,
)

logger = logging.getLogger(__name__)


class SpreadLiveBridge:
    POSITIVE_ACTION = "SELL_SPREAD"
    NEGATIVE_ACTION = "BUY_SPREAD"
    POSITIVE_DIRECTION = "LONG_BINANCE_SHORT_BYBIT"
    NEGATIVE_DIRECTION = "LONG_BYBIT_SHORT_BINANCE"
    DISCONNECTED = "Disconnected"
    CONNECTING = "Connecting"
    CONNECTED = "Connected"
    RECONNECTING = "Reconnecting"
    STALE = "Stale"

    def __init__(
        self,
        binance_adapter,
        bybit_adapter,
        publish_callback: Callable[[dict], Awaitable[None] | None],
        seed_snapshot_provider: Callable[[str], Any | Awaitable[Any]] | None = None,
        throttle_ms: int = 200,
        stale_after_ms: int = 1000,
        reconnect_backoff_seconds: tuple[float, ...] = (0.5, 1.0, 2.0, 5.0),
        now_provider: Callable[[], int] | None = None,
        sleep_func: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self._binance = binance_adapter
        self._bybit = bybit_adapter
        self._publish_callback = publish_callback
        self._seed_snapshot_provider = seed_snapshot_provider
        self._throttle_ms = int(throttle_ms)
        self._stale_after_ms = int(stale_after_ms)
        self._reconnect_backoff_seconds = reconnect_backoff_seconds
        self._now_provider = now_provider or (lambda: int(time.time() * 1000))
        self._sleep = sleep_func

        self.canonical_symbol: str | None = None
        self.connection_state = self.DISCONNECTED
        self._desired_connected = False
        self._generation = 0
        self._watchdog_task: asyncio.Task | None = None
        self._reconnect_task: asyncio.Task | None = None
        self._reconnect_attempt = 0
        self._optional_stream_tasks: dict[tuple[str, str], asyncio.Task] = {}
        self._last_publish_ms = 0
        self._last_published_payload: dict[str, Any] | None = None

        self._quotes: dict[str, dict[str, Any]] = {
            "binance": {"bid": None, "ask": None, "timestamp_ms": None},
            "bybit": {"bid": None, "ask": None, "timestamp_ms": None},
        }
        self._trades: dict[str, dict[str, Any]] = {
            "binance": {"price": None, "timestamp_ms": None, "side": None},
            "bybit": {"price": None, "timestamp_ms": None, "side": None},
        }
        self._stream_statuses: dict[tuple[str, str], str] = {}

    async def connect(self, canonical_symbol: str) -> dict:
        symbol = str(canonical_symbol or "").upper()
        if not symbol:
            raise ValueError("canonical_symbol is required")

        await self.disconnect()
        self.canonical_symbol = symbol
        self._desired_connected = True
        self._generation += 1
        self._reconnect_attempt = 0
        self.connection_state = self.CONNECTING
        self._reset_market_state()
        await self._seed_from_snapshot(symbol)
        await self._subscribe_current_symbol()
        self._ensure_watchdog()
        return await self.refresh_state(force_publish=True)

    async def disconnect(self) -> dict:
        self._desired_connected = False
        if self._reconnect_task and not self._reconnect_task.done():
            self._reconnect_task.cancel()
            try:
                await self._reconnect_task
            except asyncio.CancelledError:
                pass
        self._reconnect_task = None
        for task in list(self._optional_stream_tasks.values()):
            task.cancel()
        self._optional_stream_tasks.clear()
        if self._watchdog_task and not self._watchdog_task.done():
            self._watchdog_task.cancel()
            try:
                await self._watchdog_task
            except asyncio.CancelledError:
                pass
        self._watchdog_task = None

        await self._unsubscribe_current_symbol()
        self.canonical_symbol = None
        self.connection_state = self.DISCONNECTED
        self._reset_market_state()
        return await self.refresh_state(force_publish=True)

    @property
    def state_payload(self) -> dict[str, Any]:
        now_ms = self._now_provider()
        binance_quote = self._quotes["binance"]
        bybit_quote = self._quotes["bybit"]
        binance_trade = self._trades["binance"]
        bybit_trade = self._trades["bybit"]

        quotes_ready = all(
            value is not None
            for value in (
                binance_quote["bid"],
                binance_quote["ask"],
                bybit_quote["bid"],
                bybit_quote["ask"],
            )
        )
        binance_quote_fresh = self._is_fresh(binance_quote["timestamp_ms"], now_ms)
        bybit_quote_fresh = self._is_fresh(bybit_quote["timestamp_ms"], now_ms)
        quotes_fresh = quotes_ready and binance_quote_fresh and bybit_quote_fresh
        quote_streams_connected = (
            self._stream_statuses.get(("binance", "orderbook")) == "connected"
            and self._stream_statuses.get(("bybit", "orderbook")) == "connected"
        )

        raw_spread_abs = None
        raw_spread_pct = None
        if binance_trade["price"] is not None and bybit_trade["price"] is not None:
            raw_spread_abs, raw_spread_pct = calculate_raw_spread(
                float(binance_trade["price"]),
                float(bybit_trade["price"]),
            )

        exec_lb_sb = None
        exec_lby_sbn = None
        if quotes_ready:
            exec_lb_sb = calculate_executable_spread_long_binance_short_bybit_pct(
                buy_ask=float(binance_quote["ask"]),
                sell_bid=float(bybit_quote["bid"]),
            )
            exec_lby_sbn = calculate_executable_spread_long_bybit_short_binance_pct(
                buy_ask=float(bybit_quote["ask"]),
                sell_bid=float(binance_quote["bid"]),
            )

        trade_action = None
        spread_direction = None
        display_spread_pct = None
        if exec_lb_sb is not None and exec_lby_sbn is not None:
            if float(exec_lb_sb) >= float(exec_lby_sbn):
                trade_action = self.POSITIVE_ACTION
                spread_direction = self.POSITIVE_DIRECTION
                display_spread_pct = float(exec_lb_sb)
            else:
                trade_action = self.NEGATIVE_ACTION
                spread_direction = self.NEGATIVE_DIRECTION
                display_spread_pct = float(-exec_lby_sbn)

        is_stale = self._desired_connected and quote_streams_connected and not quotes_fresh and quotes_ready
        is_valid = bool(self._desired_connected and quote_streams_connected and quotes_fresh)
        connection_state = self.connection_state
        if not self._desired_connected or not self.canonical_symbol:
            connection_state = self.DISCONNECTED
        elif self.connection_state == self.RECONNECTING:
            connection_state = self.RECONNECTING
        elif not quote_streams_connected:
            connection_state = self.CONNECTING
        elif is_stale:
            connection_state = self.STALE
        elif quotes_fresh:
            connection_state = self.CONNECTED
        elif self.connection_state != self.DISCONNECTED:
            connection_state = self.CONNECTING

        return {
            "canonical_symbol": self.canonical_symbol,
            "connection_state": connection_state,
            "is_valid": is_valid,
            "is_stale": is_stale,
            "stale_after_ms": self._stale_after_ms,
            "updated_at_ms": now_ms,
            "trade_action": trade_action,
            "spread_direction": spread_direction,
            "display_spread_pct": display_spread_pct,
            "display_abs_spread_pct": abs(display_spread_pct) if display_spread_pct is not None else None,
            "raw_spread_abs": raw_spread_abs,
            "raw_spread_pct": raw_spread_pct,
            "exec_long_binance_short_bybit_pct": exec_lb_sb,
            "exec_long_bybit_short_binance_pct": exec_lby_sbn,
            "quotes": {
                "binance": {
                    "bid": binance_quote["bid"],
                    "ask": binance_quote["ask"],
                    "timestamp_ms": binance_quote["timestamp_ms"],
                    "age_ms": self._age_ms(binance_quote["timestamp_ms"], now_ms),
                    "is_fresh": binance_quote_fresh,
                },
                "bybit": {
                    "bid": bybit_quote["bid"],
                    "ask": bybit_quote["ask"],
                    "timestamp_ms": bybit_quote["timestamp_ms"],
                    "age_ms": self._age_ms(bybit_quote["timestamp_ms"], now_ms),
                    "is_fresh": bybit_quote_fresh,
                },
            },
            "trades": {
                "binance": {
                    "price": binance_trade["price"],
                    "timestamp_ms": binance_trade["timestamp_ms"],
                    "age_ms": self._age_ms(binance_trade["timestamp_ms"], now_ms),
                    "side": binance_trade["side"],
                },
                "bybit": {
                    "price": bybit_trade["price"],
                    "timestamp_ms": bybit_trade["timestamp_ms"],
                    "age_ms": self._age_ms(bybit_trade["timestamp_ms"], now_ms),
                    "side": bybit_trade["side"],
                },
            },
            "streams": {
                "binance_orderbook": self._stream_statuses.get(("binance", "orderbook"), "offline"),
                "bybit_orderbook": self._stream_statuses.get(("bybit", "orderbook"), "offline"),
                "binance_trades": self._stream_statuses.get(("binance", "trades"), "offline"),
                "bybit_trades": self._stream_statuses.get(("bybit", "trades"), "offline"),
            },
        }

    async def refresh_state(self, force_publish: bool = False) -> dict:
        payload = self.state_payload
        self.connection_state = payload["connection_state"]
        await self._maybe_publish(payload, force=force_publish)
        return payload

    async def _subscribe_current_symbol(self) -> None:
        if not self.canonical_symbol:
            return
        symbol = self.canonical_symbol
        generation = self._generation
        self._stream_statuses[("binance", "orderbook")] = "connecting"
        self._stream_statuses[("bybit", "orderbook")] = "connecting"
        await self._binance.connect_orderbook(
            symbol,
            lambda snapshot: self._handle_orderbook("binance", generation, snapshot),
            on_disconnect=lambda: self._handle_stream_disconnect("binance", "orderbook", generation),
        )
        await self._bybit.connect_orderbook(
            symbol,
            lambda snapshot: self._handle_orderbook("bybit", generation, snapshot),
            on_disconnect=lambda: self._handle_stream_disconnect("bybit", "orderbook", generation),
        )
        self._stream_statuses[("binance", "trades")] = "connecting"
        self._start_optional_stream_connect(
            "binance",
            "trades",
            self._binance.connect_market_trades,
            symbol,
            lambda trade: self._handle_trade("binance", generation, trade),
            on_disconnect=lambda: self._handle_stream_disconnect("binance", "trades", generation),
        )
        self._stream_statuses[("bybit", "trades")] = "connecting"
        self._start_optional_stream_connect(
            "bybit",
            "trades",
            self._bybit.connect_market_trades,
            symbol,
            lambda trade: self._handle_trade("bybit", generation, trade),
            on_disconnect=lambda: self._handle_stream_disconnect("bybit", "trades", generation),
        )

    async def _unsubscribe_current_symbol(self) -> None:
        if not self.canonical_symbol:
            return
        symbol = self.canonical_symbol
        await self._safe_disconnect(self._binance.disconnect_orderbook, symbol)
        await self._safe_disconnect(self._bybit.disconnect_orderbook, symbol)
        await self._safe_disconnect(self._binance.disconnect_market_trades, symbol)
        await self._safe_disconnect(self._bybit.disconnect_market_trades, symbol)

    async def _safe_disconnect(self, fn: Callable[[str], Awaitable[None]], symbol: str) -> None:
        try:
            await fn(symbol)
        except Exception:
            logger.debug("Ignored spread-live disconnect error for %s", symbol, exc_info=True)

    async def _seed_from_snapshot(self, symbol: str) -> None:
        if not self._seed_snapshot_provider:
            return
        snapshot = self._seed_snapshot_provider(symbol)
        if inspect.isawaitable(snapshot):
            snapshot = await snapshot
        if snapshot is None:
            return

        timestamp = getattr(snapshot, "timestamp", None)
        timestamp_ms = None
        if timestamp is not None:
            if hasattr(timestamp, "timestamp"):
                timestamp_ms = int(timestamp.timestamp() * 1000)
            else:
                try:
                    timestamp_ms = int(timestamp)
                except Exception:
                    timestamp_ms = None

        self._quotes["binance"] = {
            "bid": getattr(snapshot, "binance_bid", None),
            "ask": getattr(snapshot, "binance_ask", None),
            "timestamp_ms": timestamp_ms,
        }
        self._quotes["bybit"] = {
            "bid": getattr(snapshot, "bybit_bid", None),
            "ask": getattr(snapshot, "bybit_ask", None),
            "timestamp_ms": timestamp_ms,
        }
        self._trades["binance"] = {
            "price": getattr(snapshot, "binance_last", None),
            "timestamp_ms": timestamp_ms,
            "side": None,
        }
        self._trades["bybit"] = {
            "price": getattr(snapshot, "bybit_last", None),
            "timestamp_ms": timestamp_ms,
            "side": None,
        }

    def _start_optional_stream_connect(self, exchange_name: str, stream_name: str, fn, symbol: str, callback, on_disconnect) -> None:
        key = (exchange_name, stream_name)
        existing = self._optional_stream_tasks.get(key)
        if existing and not existing.done():
            existing.cancel()
        self._optional_stream_tasks[key] = asyncio.create_task(
            self._try_connect_optional_stream(exchange_name, stream_name, fn, symbol, callback, on_disconnect)
        )

    async def _try_connect_optional_stream(self, exchange_name: str, stream_name: str, fn, symbol: str, callback, on_disconnect) -> None:
        try:
            await fn(symbol, callback, on_disconnect=on_disconnect)
            self._stream_statuses[(exchange_name, stream_name)] = "connected"
        except Exception as exc:
            logger.warning(
                "Spread live optional stream degraded: exchange=%s stream=%s symbol=%s error=%r",
                exchange_name,
                stream_name,
                symbol,
                exc,
            )
            self._stream_statuses[(exchange_name, stream_name)] = "degraded"
            self._schedule_optional_reconnect(exchange_name, stream_name, self._generation)
        finally:
            self._optional_stream_tasks.pop((exchange_name, stream_name), None)

    def _reset_market_state(self) -> None:
        for quote in self._quotes.values():
            quote.update({"bid": None, "ask": None, "timestamp_ms": None})
        for trade in self._trades.values():
            trade.update({"price": None, "timestamp_ms": None, "side": None})
        self._stream_statuses = {
            ("binance", "orderbook"): "offline",
            ("bybit", "orderbook"): "offline",
            ("binance", "trades"): "offline",
            ("bybit", "trades"): "offline",
        }

    async def _handle_orderbook(self, exchange_name: str, generation: int, snapshot: Any) -> None:
        if generation != self._generation or not self._desired_connected:
            return
        self._stream_statuses[(exchange_name, "orderbook")] = "connected"
        self._quotes[exchange_name] = {
            "bid": float(snapshot.best_bid),
            "ask": float(snapshot.best_ask),
            "timestamp_ms": int(getattr(snapshot, "timestamp", self._now_provider())),
        }
        await self.refresh_state(force_publish=False)

    async def _handle_trade(self, exchange_name: str, generation: int, trade: dict) -> None:
        if generation != self._generation or not self._desired_connected:
            return
        self._stream_statuses[(exchange_name, "trades")] = "connected"
        self._trades[exchange_name] = {
            "price": float(trade.get("price", 0) or 0),
            "timestamp_ms": int(trade.get("timestamp", self._now_provider()) or self._now_provider()),
            "side": trade.get("side"),
        }
        await self.refresh_state(force_publish=False)

    async def _handle_stream_disconnect(self, exchange_name: str, stream_name: str, generation: int) -> None:
        if generation != self._generation or not self._desired_connected or not self.canonical_symbol:
            return
        self._stream_statuses[(exchange_name, stream_name)] = "disconnected"
        logger.warning(
            "Spread live stream disconnected: exchange=%s stream=%s symbol=%s",
            exchange_name,
            stream_name,
            self.canonical_symbol,
        )
        if stream_name == "trades":
            self._schedule_optional_reconnect(exchange_name, stream_name, generation)
            await self.refresh_state(force_publish=True)
            return
        if self._reconnect_task and not self._reconnect_task.done():
            return
        self.connection_state = self.RECONNECTING
        await self.refresh_state(force_publish=True)
        self._reconnect_task = asyncio.create_task(self._reconnect_loop(generation))

    async def _maybe_publish(self, payload: dict, force: bool = False) -> None:
        now_ms = self._now_provider()
        if (
            not force
            and self._throttle_ms > 0
            and now_ms - self._last_publish_ms < self._throttle_ms
        ):
            return
        if not force and payload == self._last_published_payload:
            return
        result = self._publish_callback(payload)
        if inspect.isawaitable(result):
            await result
        self._last_publish_ms = now_ms
        self._last_published_payload = payload

    def _ensure_watchdog(self) -> None:
        if self._watchdog_task and not self._watchdog_task.done():
            return
        self._watchdog_task = asyncio.create_task(self._watchdog_loop())

    async def _watchdog_loop(self) -> None:
        try:
            while self._desired_connected and self.canonical_symbol:
                await self._sleep(0.2)
                await self.refresh_state(force_publish=False)
        except asyncio.CancelledError:
            raise

    async def _reconnect_loop(self, generation: int) -> None:
        try:
            while self._desired_connected and generation == self._generation and self.canonical_symbol:
                delay = self._reconnect_backoff_seconds[
                    min(self._reconnect_attempt, len(self._reconnect_backoff_seconds) - 1)
                ]
                self._reconnect_attempt += 1
                await self._sleep(delay)
                if not self._desired_connected or generation != self._generation or not self.canonical_symbol:
                    return
                try:
                    await self._unsubscribe_current_symbol()
                    self._reset_market_state()
                    self.connection_state = self.CONNECTING
                    await self.refresh_state(force_publish=True)
                    await self._subscribe_current_symbol()
                    self._reconnect_attempt = 0
                    await self.refresh_state(force_publish=True)
                    return
                except Exception:
                    logger.exception("Spread live reconnect attempt failed for %s", self.canonical_symbol)
                    self.connection_state = self.RECONNECTING
                    await self.refresh_state(force_publish=True)
        except asyncio.CancelledError:
            raise
        finally:
            self._reconnect_task = None

    def _schedule_optional_reconnect(self, exchange_name: str, stream_name: str, generation: int) -> None:
        key = (exchange_name, stream_name)
        existing = self._optional_stream_tasks.get(key)
        if existing and not existing.done():
            return
        self._optional_stream_tasks[key] = asyncio.create_task(
            self._reconnect_optional_stream(exchange_name, stream_name, generation)
        )

    async def _reconnect_optional_stream(self, exchange_name: str, stream_name: str, generation: int) -> None:
        if stream_name != "trades":
            return
        symbol = self.canonical_symbol
        if not symbol:
            return
        delay = self._reconnect_backoff_seconds[
            min(self._reconnect_attempt, len(self._reconnect_backoff_seconds) - 1)
        ]
        await self._sleep(delay)
        if generation != self._generation or not self._desired_connected or self.canonical_symbol != symbol:
            return
        adapter = self._binance if exchange_name == "binance" else self._bybit
        try:
            self._stream_statuses[(exchange_name, "trades")] = "connecting"
            await adapter.connect_market_trades(
                symbol,
                lambda trade: self._handle_trade(exchange_name, generation, trade),
                on_disconnect=lambda: self._handle_stream_disconnect(exchange_name, "trades", generation),
            )
            self._stream_statuses[(exchange_name, "trades")] = "connected"
            await self.refresh_state(force_publish=True)
        except Exception as exc:
            logger.warning(
                "Spread live optional reconnect failed: exchange=%s stream=%s symbol=%s error=%r",
                exchange_name,
                stream_name,
                symbol,
                exc,
            )
            self._stream_statuses[(exchange_name, "trades")] = "degraded"
        finally:
            self._optional_stream_tasks.pop((exchange_name, "trades"), None)

    def _is_fresh(self, timestamp_ms: int | None, now_ms: int) -> bool:
        if timestamp_ms is None:
            return False
        return now_ms - int(timestamp_ms) <= self._stale_after_ms

    def _age_ms(self, timestamp_ms: int | None, now_ms: int) -> int | None:
        if timestamp_ms is None:
            return None
        return max(0, now_ms - int(timestamp_ms))
