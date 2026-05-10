"""Binance Futures (USDⓈ-M) exchange adapter.

REST endpoints for funding rates, leverage, margin type.
WebSocket streams for orderbook and user data.
WebSocket API for order placement (low latency).
"""

import asyncio
import hashlib
import hmac
import inspect
import json
import os
import re
import subprocess
import time
import logging
import uuid
from decimal import Decimal
from typing import Callable, Optional, Any
from urllib.parse import urlencode

import aiohttp

from core.exchange_base import ExchangeAdapter
from config import BINANCE_RECV_WINDOW_MS
from storage.models import FundingRate, OrderBookSnapshot, OrderResult

logger = logging.getLogger(__name__)

# ─── Binance Futures API endpoints ────────────────────────
REST_BASE = "https://fapi.binance.com"
WS_PUBLIC_STREAM_BASE = "wss://fstream.binance.com/public/ws"
WS_MARKET_STREAM_BASE = "wss://fstream.binance.com/market/ws"
WS_PRIVATE_STREAM_BASE = "wss://fstream.binance.com/private/ws"
WS_API_BASE = "wss://ws-fapi.binance.com/ws-fapi/v1"
WS_CONNECT_TIMEOUT_S = 8.0
WS_CONNECT_RETRIES = 3
DEPTH_SNAPSHOT_TIMEOUT_S = 5.0
DEPTH_SNAPSHOT_RETRIES = 3
PROXY_MIN_TIMEOUT_S = 12.0


class BinanceAdapter(ExchangeAdapter):
    """Binance USDⓈ-M Futures adapter."""

    def __init__(self):
        super().__init__("binance")
        self._session: Optional[aiohttp.ClientSession] = None
        self._ws_orderbooks: dict[str, aiohttp.ClientWebSocketResponse] = {}
        self._ws_diff_depths: dict[str, aiohttp.ClientWebSocketResponse] = {}
        self._ws_public_trades: dict[str, aiohttp.ClientWebSocketResponse] = {}
        self._ws_api: Optional[aiohttp.ClientWebSocketResponse] = None
        self._ws_user_data: Optional[aiohttp.ClientWebSocketResponse] = None
        self._listen_key: Optional[str] = None
        self._listen_key_task: Optional[asyncio.Task] = None
        self._orderbook_tasks: dict[str, asyncio.Task] = {}
        self._diff_depth_tasks: dict[str, asyncio.Task] = {}
        self._public_trade_tasks: dict[str, asyncio.Task] = {}
        self._user_data_task: Optional[asyncio.Task] = None
        self._user_data_callbacks: list[Callable] = []
        self._market_trade_callbacks: dict[str, Callable] = {}
        self._ws_api_responses: dict[str, asyncio.Future] = {}
        self._ws_api_listener_task: Optional[asyncio.Task] = None
        self._req_id_counter = 0
        self._time_offset_ms = 0
        self._last_sync_rtt_ms = 0
        self._last_server_time_ms = 0
        self._recv_window_ms = BINANCE_RECV_WINDOW_MS
        self._ws_api_lock = asyncio.Lock()
        self._time_lock = asyncio.Lock()
        self._seen_public_trade_events: set[tuple] = set()
        self._proxy_url: Optional[str] = None
        self._rest_blocked_until_ms: int = 0

    @staticmethod
    def _format_decimal(value: float | str) -> str:
        """Format numbers for Binance API without scientific notation."""
        dec = Decimal(str(value))
        text = format(dec.normalize(), "f")
        if "." in text:
            text = text.rstrip("0").rstrip(".")
        return text or "0"

    # ─── Lifecycle ───────────────────────────────────────────

    async def connect(self):
        """Create HTTP session."""
        if self._session is None or self._session.closed:
            self._proxy_url = self._detect_proxy_url()
            self._session = aiohttp.ClientSession(trust_env=True)
            if self._proxy_url:
                logger.info("Binance adapter using proxy %s", self._proxy_url)
        await self._sync_server_time()
        self._connected = True
        logger.info("Binance adapter connected (HTTP session ready)", extra=self._log_extra())

    async def disconnect(self):
        """Clean up all connections."""
        if self._listen_key_task:
            self._listen_key_task.cancel()
        if self._ws_api_listener_task:
            self._ws_api_listener_task.cancel()

        for t in self._orderbook_tasks.values():
            t.cancel()
        for t in self._diff_depth_tasks.values():
            t.cancel()
        for t in self._public_trade_tasks.values():
            t.cancel()
            
        for ws in list(self._ws_orderbooks.values()):
            if not ws.closed:
                await ws.close()
        for ws in list(self._ws_diff_depths.values()):
            if not ws.closed:
                await ws.close()
        for ws in list(self._ws_public_trades.values()):
            if not ws.closed:
                await ws.close()

        for ws in [self._ws_api, self._ws_user_data]:
            if ws and not ws.closed:
                await ws.close()

        if self._session and not self._session.closed:
            await self._session.close()

        self._connected = False
        logger.info("Binance adapter disconnected", extra=self._log_extra())

    # ─── Signing ─────────────────────────────────────────────

    async def _sync_server_time(self):
        """Sync local timestamp offset against Binance server time."""
        if self._session is None or self._session.closed:
            return
            
        async with self._time_lock:
            try:
                local_before_ms = int(time.time() * 1000)
                async with self._session_get(
                    f"{REST_BASE}/fapi/v1/time",
                    timeout=self._effective_timeout(5),
                ) as resp:
                    if resp.status != 200:
                        return
                    data = await resp.json()
                    local_after_ms = int(time.time() * 1000)
                    server_time = int(data.get("serverTime", 0))
                    if server_time:
                        local_midpoint_ms = (local_before_ms + local_after_ms) // 2
                        self._time_offset_ms = server_time - local_midpoint_ms
                        self._last_sync_rtt_ms = max(local_after_ms - local_before_ms, 0)
                        self._last_server_time_ms = server_time
            except Exception:
                # Keep previous offset if sync fails.
                pass

    async def sync_time(self) -> None:
        await self._sync_server_time()

    def get_time_offset_ms(self) -> int:
        return int(self._time_offset_ms)

    def get_clock_diagnostics(self) -> dict:
        return {
            "exchange": self.name,
            "offset_ms": int(self._time_offset_ms),
            "sync_rtt_ms": int(self._last_sync_rtt_ms),
            "server_time_ms": int(self._last_server_time_ms),
        }

    def _sign(self, params: dict, include_api_key: bool = False,
              sort_for_signature: bool = False) -> dict:
        """Add timestamp and HMAC-SHA256 signature to params."""
        signed = dict(params)
        if include_api_key:
            signed["apiKey"] = self._api_key
        signed.setdefault("recvWindow", self._recv_window_ms)
        signed["timestamp"] = int(time.time() * 1000) + self._time_offset_ms
        if sort_for_signature:
            # WS API requires alphabetical sorting before signing.
            query = urlencode(sorted(signed.items()))
        else:
            # REST signing follows the exact serialized params order.
            query = urlencode(signed)
        signature = hmac.new(
            self._api_secret.encode("utf-8"),
            query.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        signed["signature"] = signature
        return signed

    def _auth_headers(self) -> dict:
        """Headers with API key."""
        return {"X-MBX-APIKEY": self._api_key}

    def _log_extra(self, timestamp_ms: Optional[int] = None) -> dict:
        effective_ms = timestamp_ms if timestamp_ms is not None else (int(time.time() * 1000) + int(self._time_offset_ms))
        return {"exchange_time_ms": int(effective_ms)}

    @staticmethod
    def _normalize_proxy_url(proxy_value: str) -> Optional[str]:
        value = str(proxy_value or "").strip()
        if not value:
            return None
        if "://" not in value:
            value = f"http://{value}"
        return value

    def _detect_proxy_url(self) -> Optional[str]:
        for key in (
            "BINANCE_PROXY",
            "binance_proxy",
            "HTTPS_PROXY",
            "https_proxy",
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy",
        ):
            normalized = self._normalize_proxy_url(os.environ.get(key, ""))
            if normalized:
                return normalized

        if os.name != "nt":
            return None

        try:
            result = subprocess.run(
                ["netsh", "winhttp", "show", "proxy"],
                capture_output=True,
                text=True,
                timeout=2,
                check=False,
            )
            output = result.stdout or ""
            match = re.search(r"Proxy Server\(s\)\s*:\s*(.+)", output)
            if not match:
                return None
            raw_value = match.group(1).strip()
            if not raw_value or raw_value.lower().startswith("direct access"):
                return None
            if "=" in raw_value:
                parts = {}
                for item in raw_value.split(";"):
                    if "=" not in item:
                        continue
                    key, value = item.split("=", 1)
                    parts[key.strip().lower()] = value.strip()
                raw_value = parts.get("https") or parts.get("http") or next(iter(parts.values()), "")
            return self._normalize_proxy_url(raw_value)
        except Exception:
            return None

    @staticmethod
    def _safe_ws_url(url: str) -> str:
        text = str(url or "")
        if "?" not in text:
            return text
        return f"{text.split('?', 1)[0]}?..."

    def _with_proxy_kwargs(self, kwargs: dict) -> dict:
        if not self._proxy_url:
            detected = self._detect_proxy_url()
            if detected:
                self._proxy_url = detected
                logger.info("Binance adapter using proxy %s", self._proxy_url)
        if self._proxy_url and "proxy" not in kwargs:
            kwargs["proxy"] = self._proxy_url
        return kwargs

    def _effective_timeout(self, base_timeout_s: float) -> float:
        if self._proxy_url:
            return max(float(base_timeout_s), PROXY_MIN_TIMEOUT_S)
        return float(base_timeout_s)

    def _rest_is_temporarily_blocked(self) -> bool:
        return int(time.time() * 1000) < int(self._rest_blocked_until_ms or 0)

    def _register_rest_rate_limit(self, body_text: str, *, default_backoff_ms: int = 60_000) -> None:
        now_ms = int(time.time() * 1000)
        match = re.search(r"banned until (\d+)", str(body_text or ""))
        if match:
            self._rest_blocked_until_ms = max(self._rest_blocked_until_ms, int(match.group(1)))
            return
        self._rest_blocked_until_ms = max(self._rest_blocked_until_ms, now_ms + default_backoff_ms)

    def _session_get(self, url: str, **kwargs):
        return self._session.get(url, **self._with_proxy_kwargs(kwargs))

    def _session_post(self, url: str, **kwargs):
        return self._session.post(url, **self._with_proxy_kwargs(kwargs))

    def _session_put(self, url: str, **kwargs):
        return self._session.put(url, **self._with_proxy_kwargs(kwargs))

    def _session_delete(self, url: str, **kwargs):
        return self._session.delete(url, **self._with_proxy_kwargs(kwargs))

    async def _session_ws_connect(self, url: str, **kwargs):
        return await self._session.ws_connect(url, **self._with_proxy_kwargs(kwargs))

    async def _ws_connect_with_retry(self, url: str, *, label: str) -> aiohttp.ClientWebSocketResponse:
        last_error: Optional[Exception] = None
        for attempt in range(WS_CONNECT_RETRIES):
            try:
                proxy_hint = self._proxy_url or self._detect_proxy_url()
                if proxy_hint and not self._proxy_url:
                    self._proxy_url = proxy_hint
                    logger.info("Binance adapter using proxy %s", self._proxy_url)
                logger.info(
                    "Binance %s connect attempt %s/%s url=%s proxy=%s timeout_ms=%s",
                    label,
                    attempt + 1,
                    WS_CONNECT_RETRIES,
                    self._safe_ws_url(url),
                    "on" if proxy_hint else "off",
                    int(self._effective_timeout(WS_CONNECT_TIMEOUT_S) * 1000),
                )
                return await asyncio.wait_for(
                    self._session_ws_connect(url),
                    timeout=self._effective_timeout(WS_CONNECT_TIMEOUT_S),
                )
            except Exception as exc:
                last_error = exc
                if attempt + 1 < WS_CONNECT_RETRIES:
                    logger.warning(
                        "Binance %s connect attempt %s/%s failed: %s",
                        label,
                        attempt + 1,
                        WS_CONNECT_RETRIES,
                        repr(exc),
                    )
                    await asyncio.sleep(0.1)
                    continue
                raise
        raise last_error or TimeoutError(f"Binance {label} connect failed")

    @staticmethod
    def _diag_fields(**fields) -> str:
        parts = []
        for key, value in fields.items():
            if value is None:
                continue
            text = str(value)
            if text == "":
                continue
            parts.append(f"{key}={text}")
        return " ".join(parts)

    # ─── REST: Funding rates (public, no auth) ───────────────

    async def get_funding_rates(self) -> list[FundingRate]:
        """Get all current funding rates from premiumIndex."""
        if self._rest_is_temporarily_blocked():
            return []
        url = f"{REST_BASE}/fapi/v1/premiumIndex"
        try:
            async with self._session_get(url) as resp:
                if resp.status != 200:
                    if resp.status in (418, 429):
                        self._register_rest_rate_limit(await resp.text())
                    logger.error(f"Binance funding rates error: {resp.status}")
                    return []
                data = await resp.json()

            rates = []
            now = int(time.time() * 1000)
            for item in data:
                rate = float(item.get("lastFundingRate", 0))
                # Only include negative funding rates
                if rate < 0:
                    rates.append(FundingRate(
                        symbol=item["symbol"],
                        exchange="binance",
                        rate=rate,
                        next_funding_time=int(item.get("nextFundingTime", 0)),
                        mark_price=float(item.get("markPrice", 0)),
                        timestamp=now,
                    ))
            return rates
        except Exception as e:
            logger.warning(f"Binance get_funding_rates network warning: {e}")
            return []

    async def get_mark_price(self, symbol: str) -> Optional[float]:
        """Get current mark price for a specific symbol."""
        url = f"{REST_BASE}/fapi/v1/premiumIndex"
        params = {"symbol": symbol}
        try:
            async with self._session_get(url, params=params) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()
                # When symbol is provided, it returns a single dict, not a list
                return float(data.get("markPrice", 0))
        except Exception as e:
            logger.error(f"Binance get_mark_price error: {e}")
            return None

    async def get_market_tickers(self) -> list[dict]:
        """Get bulk public last/bid/ask snapshots for all futures tickers."""
        if self._rest_is_temporarily_blocked():
            return []

        price_url = f"{REST_BASE}/fapi/v1/ticker/price"
        book_url = f"{REST_BASE}/fapi/v1/ticker/bookTicker"
        try:
            async with self._session_get(price_url) as resp:
                if resp.status != 200:
                    if resp.status in (418, 429):
                        self._register_rest_rate_limit(await resp.text())
                    logger.error(f"Binance ticker price error: {resp.status}")
                    return []
                price_rows = await resp.json()

            async with self._session_get(book_url) as resp:
                if resp.status != 200:
                    if resp.status in (418, 429):
                        self._register_rest_rate_limit(await resp.text())
                    logger.error(f"Binance book ticker error: {resp.status}")
                    return []
                book_rows = await resp.json()

            last_prices = {}
            for item in price_rows:
                symbol = str(item.get("symbol", "")).upper()
                if not symbol:
                    continue
                try:
                    last_prices[symbol] = float(item.get("price", 0) or 0)
                except Exception:
                    continue

            now_ms = int(time.time() * 1000)
            snapshots = []
            for item in book_rows:
                symbol = str(item.get("symbol", "")).upper()
                if not symbol or symbol not in last_prices:
                    continue
                try:
                    bid = float(item.get("bidPrice", 0) or 0)
                    ask = float(item.get("askPrice", 0) or 0)
                except Exception:
                    continue
                snapshots.append(
                    {
                        "symbol": symbol,
                        "last": last_prices[symbol],
                        "bid": bid,
                        "ask": ask,
                        "timestamp": now_ms,
                    }
                )
            return snapshots
        except Exception as e:
            logger.warning(f"Binance get_market_tickers network warning: {e}")
            return []

    async def get_klines(
        self,
        symbol: str,
        interval: str,
        start_time_ms: int,
        end_time_ms: int | None = None,
        limit: int = 1000,
    ) -> list[dict]:
        """Get public futures klines for chart backfill."""
        if self._rest_is_temporarily_blocked():
            return []

        url = f"{REST_BASE}/fapi/v1/klines"
        params = {
            "symbol": str(symbol).upper(),
            "interval": interval,
            "startTime": int(start_time_ms),
            "limit": int(limit),
        }
        if end_time_ms is not None:
            params["endTime"] = int(end_time_ms)

        try:
            async with self._session_get(url, params=params) as resp:
                if resp.status != 200:
                    if resp.status in (418, 429):
                        self._register_rest_rate_limit(await resp.text())
                    logger.error(f"Binance get_klines error: {resp.status}")
                    return []
                data = await resp.json()
            return [
                {
                    "open_time": int(item[0]),
                    "open": item[1],
                    "high": item[2],
                    "low": item[3],
                    "close": item[4],
                    "volume": item[5],
                }
                for item in data
            ]
        except Exception as e:
            logger.warning(f"Binance get_klines network warning: {e}")
            return []

    # ─── REST: Exchange info ─────────────────────────────────

    async def get_exchange_info(self, symbol: str) -> dict:
        """Get instrument details (tick size, lot size)."""
        url = f"{REST_BASE}/fapi/v1/exchangeInfo"
        try:
            async with self._session_get(url) as resp:
                data = await resp.json()

            for s in data.get("symbols", []):
                if s["symbol"] == symbol:
                    tick_size = 0.01
                    step_size = 0.001
                    for f in s.get("filters", []):
                        if f["filterType"] == "PRICE_FILTER":
                            tick_size = float(f["tickSize"])
                        elif f["filterType"] == "LOT_SIZE":
                            step_size = float(f["stepSize"])
                    return {
                        "symbol": symbol,
                        "tick_size": tick_size,
                        "step_size": step_size,
                        "price_precision": s.get("pricePrecision", 2),
                        "quantity_precision": s.get("quantityPrecision", 3),
                    }
            return {}
        except Exception as e:
            logger.error(f"Binance get_exchange_info error: {e}")
            return {}

    # ─── REST: Leverage & margin (auth required) ─────────────

    async def set_leverage(self, symbol: str, leverage: int) -> bool:
        """Set leverage for a symbol."""
        url = f"{REST_BASE}/fapi/v1/leverage"
        for attempt in range(2):
            params = self._sign({"symbol": symbol, "leverage": leverage})
            try:
                async with self._session_post(
                    url, params=params, headers=self._auth_headers()
                ) as resp:
                    if resp.status == 200:
                        logger.info(f"Binance leverage set: {symbol} = {leverage}x")
                        return True
                    body_text = await resp.text()
                    body = {}
                    try:
                        body = json.loads(body_text)
                    except Exception:
                        pass
                    if body.get("code") == -1021 and attempt == 0:
                        await self._sync_server_time()
                        continue
                    logger.error(f"Binance set_leverage error: {resp.status} {body_text}")
                    return False
            except Exception as e:
                logger.error(f"Binance set_leverage error: {e}")
                return False
        return False

    async def set_margin_type(self, symbol: str, margin_type: str = "CROSSED") -> bool:
        """Set margin type to CROSSED."""
        url = f"{REST_BASE}/fapi/v1/marginType"
        for attempt in range(2):
            params = self._sign({"symbol": symbol, "marginType": margin_type})
            try:
                async with self._session_post(
                    url, params=params, headers=self._auth_headers()
                ) as resp:
                    if resp.status == 200:
                        logger.info(f"Binance margin type set: {symbol} = {margin_type}")
                        return True
                    body = await resp.json()
                    # -4046 = No need to change margin type (already set)
                    if body.get("code") == -4046:
                        return True
                    if body.get("code") == -1021 and attempt == 0:
                        await self._sync_server_time()
                        continue
                    logger.error(f"Binance set_margin_type error: {resp.status} {body}")
                    return False
            except Exception as e:
                logger.error(f"Binance set_margin_type error: {e}")
                return False
        return False

    # ─── WebSocket: Orderbook stream ─────────────────────────

    async def connect_orderbook(self, symbol: str,
                                 callback: Callable[[OrderBookSnapshot], Any],
                                 on_disconnect: Callable[[], Any] | None = None):
        """Subscribe to top-of-book updates (depth5@100ms) for a specific symbol."""
        if symbol in self._orderbook_tasks:
            await self.disconnect_orderbook(symbol)

        stream = f"{symbol.lower()}@depth5@100ms"
        url = f"{WS_PUBLIC_STREAM_BASE}/{stream}"

        async def _listen():
            was_cancelled = False
            try:
                ws = await self._session_ws_connect(url)
                self._ws_orderbooks[symbol] = ws
                logger.info(f"Binance orderbook WS connected: {symbol}", extra=self._log_extra())
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(msg.data)
                        bids = data.get("b", [])
                        asks = data.get("a", [])
                        if bids and asks:
                            snapshot = OrderBookSnapshot(
                                best_bid=float(bids[0][0]),
                                best_bid_qty=float(bids[0][1]),
                                best_ask=float(asks[0][0]),
                                best_ask_qty=float(asks[0][1]),
                                timestamp=data.get("T", int(time.time() * 1000)),
                            )
                            await callback(snapshot)
                    elif msg.type in (aiohttp.WSMsgType.CLOSED,
                                      aiohttp.WSMsgType.ERROR):
                        break
            except asyncio.CancelledError:
                was_cancelled = True
                raise
            except Exception as e:
                logger.error(f"Binance orderbook WS error ({symbol}): {e}")
            finally:
                if symbol in self._ws_orderbooks:
                    del self._ws_orderbooks[symbol]
                if not was_cancelled and on_disconnect:
                    result = on_disconnect()
                    if inspect.isawaitable(result):
                        await result

        self._orderbook_tasks[symbol] = asyncio.create_task(_listen())

    async def disconnect_orderbook(self, symbol: str):
        """Close orderbook WebSocket for a specific symbol."""
        if symbol in self._orderbook_tasks:
            self._orderbook_tasks[symbol].cancel()
            del self._orderbook_tasks[symbol]
        
        if symbol in self._ws_orderbooks:
            ws = self._ws_orderbooks[symbol]
            if not ws.closed:
                await ws.close()
            del self._ws_orderbooks[symbol]

    async def connect_diff_depth(self, symbol: str, callback: Callable[[dict], Any]):
        """Subscribe to incremental full-book depth updates for a specific symbol."""
        if symbol in self._diff_depth_tasks:
            await self.disconnect_diff_depth(symbol)

        stream = f"{symbol.lower()}@depth@100ms"
        url = f"{WS_PUBLIC_STREAM_BASE}/{stream}"
        loop = asyncio.get_running_loop()
        connected_future: asyncio.Future[bool] = loop.create_future()

        async def _listen():
            try:
                ws = await self._ws_connect_with_retry(url, label=f"diff depth {symbol}")
                self._ws_diff_depths[symbol] = ws
                if not connected_future.done():
                    connected_future.set_result(True)
                logger.info(f"Binance diff depth WS connected: {symbol}", extra=self._log_extra())
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(msg.data)
                        if data.get("e") == "depthUpdate":
                            await callback(data)
                    elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        break
            except asyncio.CancelledError:
                if not connected_future.done():
                    connected_future.cancel()
                raise
            except Exception as e:
                if not connected_future.done():
                    connected_future.set_exception(e)
                logger.error(f"Binance diff depth WS error ({symbol}): {e!r}")
            finally:
                self._ws_diff_depths.pop(symbol, None)

        self._diff_depth_tasks[symbol] = asyncio.create_task(_listen())
        try:
            await connected_future
        except asyncio.CancelledError:
            await self.disconnect_diff_depth(symbol)
            raise
        except Exception:
            await self.disconnect_diff_depth(symbol)
            raise

    async def disconnect_diff_depth(self, symbol: str):
        """Close diff-depth WebSocket for a specific symbol."""
        if symbol in self._diff_depth_tasks:
            task = self._diff_depth_tasks.pop(symbol)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        if symbol in self._ws_diff_depths:
            ws = self._ws_diff_depths[symbol]
            if not ws.closed:
                await ws.close()
            self._ws_diff_depths.pop(symbol, None)

    async def get_depth_snapshot(self, symbol: str, limit: int = 1000) -> dict:
        """Get full depth REST snapshot for local-orderbook bootstrap."""
        if self._rest_is_temporarily_blocked():
            return {}
        url = f"{REST_BASE}/fapi/v1/depth"
        params = {"symbol": symbol, "limit": limit}
        for attempt in range(DEPTH_SNAPSHOT_RETRIES):
            try:
                async with self._session_get(
                    url,
                    params=params,
                    timeout=self._effective_timeout(DEPTH_SNAPSHOT_TIMEOUT_S),
                ) as resp:
                    if resp.status != 200:
                        body_text = await resp.text()
                        if resp.status in (418, 429):
                            self._register_rest_rate_limit(body_text)
                        logger.error(f"Binance get_depth_snapshot error: {resp.status} {body_text}")
                        return {}
                    data = await resp.json()
                    return data if isinstance(data, dict) else {}
            except Exception as e:
                if attempt + 1 < DEPTH_SNAPSHOT_RETRIES:
                    logger.warning(
                        "Binance get_depth_snapshot retry %s/%s for %s: %s",
                        attempt + 1,
                        DEPTH_SNAPSHOT_RETRIES,
                        symbol,
                        repr(e),
                    )
                    await asyncio.sleep(0.1)
                    continue
                logger.error(f"Binance get_depth_snapshot error: {e!r}")
                return {}
        return {}

    async def connect_market_trades(self, symbol: str, callback: Callable[[dict], Any], on_disconnect: Callable[[], Any] | None = None):
        """Subscribe to real-time aggregated public trades for a symbol."""
        if symbol in self._public_trade_tasks:
            await self.disconnect_market_trades(symbol)

        stream = f"{symbol.lower()}@aggTrade"
        url = f"{WS_MARKET_STREAM_BASE}/{stream}"
        self._market_trade_callbacks[symbol] = callback
        loop = asyncio.get_running_loop()
        connected_future: asyncio.Future[bool] = loop.create_future()

        async def _listen():
            was_cancelled = False
            try:
                ws = await self._ws_connect_with_retry(url, label=f"market trade {symbol}")
                self._ws_public_trades[symbol] = ws
                if not connected_future.done():
                    connected_future.set_result(True)
                logger.info(f"Binance market trade WS connected: {symbol}", extra=self._log_extra())
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(msg.data)
                        if data.get("e") != "aggTrade":
                            continue
                        trade_id = data.get("a")
                        trade_ts = int(data.get("T", 0) or 0)
                        price = float(data.get("p", 0) or 0)
                        event_key = (symbol, trade_id, trade_ts, price)
                        if event_key in self._seen_public_trade_events:
                            continue
                        self._seen_public_trade_events.add(event_key)
                        if len(self._seen_public_trade_events) > 4096:
                            self._seen_public_trade_events.clear()
                        side = "Sell" if bool(data.get("m")) else "Buy"
                        cb = self._market_trade_callbacks.get(symbol)
                        if cb:
                            await cb({
                                "symbol": data.get("s", symbol),
                                "price": price,
                                "timestamp": trade_ts or int(time.time() * 1000),
                                "side": side,
                            })
                    elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        break
            except asyncio.CancelledError:
                was_cancelled = True
                if not connected_future.done():
                    connected_future.cancel()
                raise
            except Exception as e:
                if not connected_future.done():
                    connected_future.set_exception(e)
                logger.error(f"Binance market trade WS error ({symbol}): {e!r}")
            finally:
                self._ws_public_trades.pop(symbol, None)
                self._market_trade_callbacks.pop(symbol, None)
                if not was_cancelled and on_disconnect:
                    result = on_disconnect()
                    if inspect.isawaitable(result):
                        await result

        self._public_trade_tasks[symbol] = asyncio.create_task(_listen())
        try:
            await connected_future
        except asyncio.CancelledError:
            await self.disconnect_market_trades(symbol)
            raise
        except Exception:
            await self.disconnect_market_trades(symbol)
            raise

    async def disconnect_market_trades(self, symbol: str):
        """Close public trade WebSocket for a specific symbol."""
        if symbol in self._public_trade_tasks:
            task = self._public_trade_tasks.pop(symbol)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        if symbol in self._ws_public_trades:
            ws = self._ws_public_trades[symbol]
            if not ws.closed:
                await ws.close()
            self._ws_public_trades.pop(symbol, None)
        self._market_trade_callbacks.pop(symbol, None)

    # ─── WebSocket: User data stream ─────────────────────────

    async def _get_listen_key(self) -> str:
        """Get or refresh listenKey for user data stream."""
        url = f"{REST_BASE}/fapi/v1/listenKey"
        async with self._session_post(
            url, headers=self._auth_headers()
        ) as resp:
            data = await resp.json()
            return data["listenKey"]

    async def _keep_alive_listen_key(self):
        """Refresh listenKey every 30 minutes."""
        try:
            while True:
                await asyncio.sleep(1800)  # 30 min
                url = f"{REST_BASE}/fapi/v1/listenKey"
                await self._session_put(url, headers=self._auth_headers())
                logger.debug("Binance listenKey refreshed")
        except asyncio.CancelledError:
            pass

    async def connect_user_data(self, callback: Callable[[dict], Any]):
        """Subscribe to account-level user data stream. Supports multiple callbacks."""
        if callback not in self._user_data_callbacks:
            self._user_data_callbacks.append(callback)
            
        if self._ws_user_data and not self._ws_user_data.closed:
            return

        self._listen_key = await self._get_listen_key()
        url = (
            f"{WS_PRIVATE_STREAM_BASE}"
            f"?listenKey={self._listen_key}"
            "&events=ORDER_TRADE_UPDATE/ACCOUNT_UPDATE"
        )

        # Start keepalive
        if not self._listen_key_task or self._listen_key_task.done():
            self._listen_key_task = asyncio.create_task(self._keep_alive_listen_key())

        async def _listen():
            try:
                self._ws_user_data = await self._session_ws_connect(url)
                logger.info("Binance user data WS connected", extra=self._log_extra())
                async for msg in self._ws_user_data:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(msg.data)
                        # Dispatch to all registered listeners
                        for cb in list(self._user_data_callbacks):
                            try:
                                await cb(data)
                            except Exception:
                                pass
                    elif msg.type in (aiohttp.WSMsgType.CLOSED,
                                      aiohttp.WSMsgType.ERROR):
                        break
            except asyncio.CancelledError:
                pass
            except Exception as e:
                logger.error(f"Binance user data WS error: {e}")
            finally:
                self._ws_user_data = None

        if not self._user_data_task or self._user_data_task.done():
            self._user_data_task = asyncio.create_task(_listen())

    async def disconnect_user_data(self, callback: Optional[Callable] = None):
        """Remove a callback and close user-data stream if no listeners remain."""
        if callback in self._user_data_callbacks:
            self._user_data_callbacks.remove(callback)
            
        if not self._user_data_callbacks:
            if self._listen_key_task:
                self._listen_key_task.cancel()
                self._listen_key_task = None
            if self._user_data_task:
                self._user_data_task.cancel()
                self._user_data_task = None
            if self._ws_user_data and not self._ws_user_data.closed:
                await self._ws_user_data.close()
                self._ws_user_data = None

    # ─── WebSocket API: Order operations (low latency) ───────

    async def _ensure_ws_api(self):
        """Ensure WebSocket API connection is active."""
        if self._ws_api and not self._ws_api.closed:
            return

        async with self._ws_api_lock:
            # Re-check inside lock
            if self._ws_api and not self._ws_api.closed:
                return

            self._ws_api = await self._ws_connect_with_retry(WS_API_BASE, label="ws api")
            logger.info("Binance WS API connected", extra=self._log_extra())

        # Start listener for responses
        async def _listen_responses():
            try:
                async for msg in self._ws_api:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(msg.data)
                        req_id = data.get("id")
                        if req_id and req_id in self._ws_api_responses:
                            fut = self._ws_api_responses.pop(req_id)
                            if not fut.done():
                                fut.set_result(data)
                    elif msg.type in (aiohttp.WSMsgType.CLOSED,
                                      aiohttp.WSMsgType.ERROR):
                        break
            except asyncio.CancelledError:
                pass
            except Exception as e:
                logger.error(f"Binance WS API listener error: {e}")

        self._ws_api_listener_task = asyncio.create_task(_listen_responses())

    async def _ws_api_request(self, method: str, params: dict,
                               timeout: float = 5.0) -> dict:
        """Send a signed request via WebSocket API and wait for response."""
        await self._ensure_ws_api()
        request_started = time.perf_counter()
        symbol = str(params.get("symbol", "")).upper()
        client_order_id = str(params.get("newClientOrderId", ""))

        for attempt in range(2):
            self._req_id_counter += 1
            req_id = str(self._req_id_counter)

            # Sign the params
            signed_params = self._sign(
                dict(params),
                include_api_key=True,
                sort_for_signature=True,
            )

            request = {
                "id": req_id,
                "method": method,
                "params": signed_params,
            }

            # Create future for response
            loop = asyncio.get_event_loop()
            fut = loop.create_future()
            self._ws_api_responses[req_id] = fut

            logger.info(
                "WS_API_SEND %s",
                self._diag_fields(
                    method=method,
                    instrument=f"{self.name}:{symbol}" if symbol else self.name,
                    client_order_id=client_order_id,
                    req_id=req_id,
                    attempt=attempt + 1,
                    timeout_ms=int(timeout * 1000),
                ),
            )
            await self._ws_api.send_json(request)
            logger.info(
                "WS_API_SEND_DONE %s",
                self._diag_fields(
                    method=method,
                    instrument=f"{self.name}:{symbol}" if symbol else self.name,
                    client_order_id=client_order_id,
                    req_id=req_id,
                    elapsed_ms=int((time.perf_counter() - request_started) * 1000),
                ),
            )

            try:
                result = await asyncio.wait_for(fut, timeout=timeout)
            except asyncio.TimeoutError:
                self._ws_api_responses.pop(req_id, None)
                logger.warning(
                    "WS_API_TIMEOUT %s",
                    self._diag_fields(
                        method=method,
                        instrument=f"{self.name}:{symbol}" if symbol else self.name,
                        client_order_id=client_order_id,
                        req_id=req_id,
                        elapsed_ms=int((time.perf_counter() - request_started) * 1000),
                    ),
                )
                raise TimeoutError(f"WS API request timed out: {method}")

            error_code = result.get("error", {}).get("code")
            result_payload = result.get("result", {}) if isinstance(result.get("result"), dict) else {}
            logger.info(
                "WS_API_ACK %s",
                self._diag_fields(
                    method=method,
                    instrument=f"{self.name}:{symbol}" if symbol else self.name,
                    client_order_id=client_order_id,
                    req_id=req_id,
                    elapsed_ms=int((time.perf_counter() - request_started) * 1000),
                    error_code=error_code,
                    exchange_update_ms=result_payload.get("updateTime"),
                    transact_ms=result_payload.get("transactTime"),
                ),
            )
            if error_code == -1021 and attempt == 0:
                await self._sync_server_time()
                continue
            return result

        return {"error": {"code": -1021, "msg": "Timestamp out of recvWindow"}}

    async def prepare_trading_channel(self, symbol: str) -> None:
        """Low-latency warmup: pre-connect WS API and sync time."""
        try:
            logger.info(f"Pre-warming trading channel for {symbol}...", extra=self._log_extra())
            await asyncio.gather(
                self._sync_server_time(),
                self._ensure_ws_api(),
            )
        except Exception as e:
            logger.warning(f"Binance WS API prewarm failed for {symbol}: {e!r}", extra=self._log_extra())

    def is_trading_channel_ready(self) -> bool:
        return bool(self._ws_api and not self._ws_api.closed)

    def is_market_trades_connected(self, symbol: str) -> bool:
        ws = self._ws_public_trades.get(str(symbol or "").upper())
        return bool(ws and not ws.closed)

    def is_diff_depth_connected(self, symbol: str) -> bool:
        ws = self._ws_diff_depths.get(str(symbol or "").upper())
        return bool(ws and not ws.closed)

    async def _place_order_rest(self, base_params: dict, is_market_close: bool = False, suppress: bool = False) -> OrderResult:
        url = f"{REST_BASE}/fapi/v1/order"
        for attempt in range(2):
            params = self._sign(base_params)
            try:
                async with self._session_post(url, params=params, headers=self._auth_headers()) as resp:
                    body_text = await resp.text()
                    if resp.status == 200:
                        data = {}
                        try:
                            data = json.loads(body_text) if body_text else {}
                        except Exception:
                            pass
                        res = OrderResult(
                            order_id=str(data.get("orderId", "")),
                            status=data.get("status", "UNKNOWN"),
                            filled_price=float(data["avgPrice"]) if data.get("avgPrice") and float(data.get("avgPrice", 0)) > 0 else None,
                            filled_qty=float(data["executedQty"]) if data.get("executedQty") else None,
                            timestamp=data.get("updateTime", int(time.time() * 1000)),
                            client_order_id=data.get("clientOrderId") or base_params.get("newClientOrderId"),
                            exchange_update_time=data.get("updateTime"),
                            transact_time=data.get("updateTime"),
                        )
                        res._source = "REST"
                        return res
                        
                    body = {}
                    try:
                        body = json.loads(body_text)
                    except Exception:
                        pass
                        
                    error_code = body.get("code")
                    if error_code == -2022 and is_market_close:
                        if suppress:
                            logger.debug(f"REST reduceOnly rejected (no pos): {base_params['symbol']} {base_params['side']}")
                        res = OrderResult(order_id="", status="NO_POSITION")
                        res._source = "REST"
                        return res
                        
                    if error_code in (-2011, -1008, -4116):
                        res = OrderResult(order_id="", status="DUPLICATE")
                        res._source = "REST"
                        return res
                        
                    if error_code == -1021 and attempt == 0:
                        await self._sync_server_time()
                        continue
                        
                    logger.error(f"Binance order REST error: {resp.status} {body_text}")
                    res = OrderResult(order_id="", status="ERROR", timestamp=int(time.time() * 1000))
                    res._source = "REST"
                    return res
            except Exception as e:
                logger.error(f"Binance _place_order_rest error: {e}")
                res = OrderResult(order_id="", status="ERROR")
                res._source = "REST"
                return res
        res = OrderResult(order_id="", status="ERROR")
        res._source = "REST"
        return res

    async def _place_order_ws(self, base_params: dict, is_market_close: bool = False, suppress: bool = False) -> OrderResult:
        try:
            resp = await self._ws_api_request("order.place", base_params)
            if "result" in resp:
                r = resp["result"]
                res = OrderResult(
                    order_id=str(r.get("orderId", "")),
                    status=r.get("status", "UNKNOWN"),
                    filled_price=float(r["avgPrice"]) if r.get("avgPrice") and float(r.get("avgPrice", 0)) > 0 else None,
                    filled_qty=float(r["executedQty"]) if r.get("executedQty") else None,
                    timestamp=r.get("updateTime", int(time.time() * 1000)),
                    client_order_id=r.get("clientOrderId") or base_params.get("newClientOrderId"),
                    exchange_update_time=r.get("updateTime"),
                    transact_time=r.get("transactTime"),
                )
                res._source = "WS"
                return res
                
            error = resp.get("error", {})
            error_code = error.get("code")
            
            if error_code == -2022 and is_market_close:
                if suppress:
                    logger.debug(f"WS reduceOnly rejected (no pos): {base_params['symbol']} {base_params['side']}")
                res = OrderResult(order_id="", status="NO_POSITION")
                res._source = "WS"
                return res
                
            if error_code in (-2011, -1008, -4116):
                res = OrderResult(order_id="", status="DUPLICATE")
                res._source = "WS"
                return res
                
            logger.error(f"Binance order WS error: {error}")
            res = OrderResult(order_id="", status="ERROR")
            res._source = "WS"
            return res
        except Exception as e:
            res = OrderResult(order_id="", status="ERROR")
            res._source = "WS"
            return res

    async def _get_order_by_client_order_id(
        self,
        symbol: str,
        client_order_id: str,
    ) -> Optional[OrderResult]:
        """Fetch order status by origClientOrderId for idempotent recovery."""
        if not client_order_id:
            return None

        url = f"{REST_BASE}/fapi/v1/order"
        for attempt in range(2):
            params = self._sign({
                "symbol": symbol,
                "origClientOrderId": client_order_id,
            })
            try:
                async with self._session_get(
                    url, params=params, headers=self._auth_headers()
                ) as resp:
                    body_text = await resp.text()
                    if resp.status == 200:
                        data = {}
                        try:
                            data = json.loads(body_text) if body_text else {}
                        except Exception:
                            data = {}

                        avg_price = None
                        if data.get("avgPrice"):
                            try:
                                p = float(data.get("avgPrice", 0))
                                avg_price = p if p > 0 else None
                            except Exception:
                                avg_price = None

                        filled_qty = None
                        if data.get("executedQty"):
                            try:
                                q = float(data.get("executedQty", 0))
                                filled_qty = q if q > 0 else None
                            except Exception:
                                filled_qty = None

                        res = OrderResult(
                            order_id=str(data.get("orderId", "")),
                            status=data.get("status", "UNKNOWN"),
                            filled_price=avg_price,
                            filled_qty=filled_qty,
                            timestamp=data.get("updateTime", int(time.time() * 1000)),
                            client_order_id=data.get("clientOrderId") or client_order_id,
                            exchange_update_time=data.get("updateTime"),
                            transact_time=data.get("time"),
                        )
                        res._source = "LOOKUP"
                        return res

                    body = {}
                    try:
                        body = json.loads(body_text) if body_text else {}
                    except Exception:
                        body = {}
                    if body.get("code") == -1021 and attempt == 0:
                        await self._sync_server_time()
                        continue
                    if body.get("code") == -2013:
                        return None
                    logger.error(
                        f"Binance get_order_by_client_order_id error: {resp.status} {body_text}"
                    )
                    return None
            except Exception as e:
                logger.error(f"Binance get_order_by_client_order_id error: {e}")
                return None
        return None

    async def _submit_order_with_fallback(
        self,
        base_params: dict,
        *,
        is_market_close: bool = False,
        suppress: bool = False,
        action_label: str = "order",
    ) -> OrderResult:
        """Submit one logical order without cross-transport duplication."""
        start_req = time.perf_counter()
        symbol = str(base_params.get("symbol", "")).upper()
        client_order_id = str(base_params.get("newClientOrderId", ""))
        instrument = f"{self.name}:{symbol}" if symbol else self.name
        logger.info(
            "ORDER_SUBMIT_START %s",
            self._diag_fields(
                action=action_label,
                instrument=instrument,
                client_order_id=client_order_id,
            ),
        )

        ws_result = await self._place_order_ws(
            base_params,
            is_market_close=is_market_close,
            suppress=suppress,
        )
        logger.info(
            "ORDER_WS_RESULT %s",
            self._diag_fields(
                action=action_label,
                instrument=instrument,
                client_order_id=client_order_id,
                status=ws_result.status,
                source=getattr(ws_result, "_source", "WS"),
                order_id=ws_result.order_id,
                exchange_update_ms=ws_result.exchange_update_time,
                transact_ms=ws_result.transact_time,
                elapsed_ms=int((time.perf_counter() - start_req) * 1000),
            ),
        )
        if ws_result.status not in ("ERROR", "DUPLICATE"):
            if ws_result.status != "NO_POSITION":
                latency = int((time.perf_counter() - start_req) * 1000)
                src = getattr(ws_result, "_source", "WS")
                logger.debug(f"FASTEST {action_label} executed via {src} in {latency}ms")
            return ws_result

        logger.info(
            "ORDER_LOOKUP_START %s",
            self._diag_fields(
                action=action_label,
                instrument=instrument,
                client_order_id=client_order_id,
                reason="after_ws_uncertainty",
                elapsed_ms=int((time.perf_counter() - start_req) * 1000),
            ),
        )
        recovered = await self._get_order_by_client_order_id(symbol, client_order_id)
        if recovered:
            latency = int((time.perf_counter() - start_req) * 1000)
            logger.warning(
                "ORDER_LOOKUP_HIT %s",
                self._diag_fields(
                    action=action_label,
                    instrument=instrument,
                    client_order_id=client_order_id,
                    reason="after_ws_uncertainty",
                    status=recovered.status,
                    order_id=recovered.order_id,
                    exchange_update_ms=recovered.exchange_update_time,
                    transact_ms=recovered.transact_time,
                    elapsed_ms=latency,
                ),
            )
            return recovered
        logger.warning(
            "ORDER_LOOKUP_MISS %s",
            self._diag_fields(
                action=action_label,
                instrument=instrument,
                client_order_id=client_order_id,
                reason="after_ws_uncertainty",
                elapsed_ms=int((time.perf_counter() - start_req) * 1000),
            ),
        )

        logger.warning(
            "ORDER_REST_START %s",
            self._diag_fields(
                action=action_label,
                instrument=instrument,
                client_order_id=client_order_id,
                elapsed_ms=int((time.perf_counter() - start_req) * 1000),
            ),
        )
        rest_result = await self._place_order_rest(
            base_params,
            is_market_close=is_market_close,
            suppress=suppress,
        )
        logger.warning(
            "ORDER_REST_RESULT %s",
            self._diag_fields(
                action=action_label,
                instrument=instrument,
                client_order_id=client_order_id,
                status=rest_result.status,
                source=getattr(rest_result, "_source", "REST"),
                order_id=rest_result.order_id,
                exchange_update_ms=rest_result.exchange_update_time,
                transact_ms=rest_result.transact_time,
                elapsed_ms=int((time.perf_counter() - start_req) * 1000),
            ),
        )
        if rest_result.status not in ("ERROR", "DUPLICATE"):
            if rest_result.status != "NO_POSITION":
                latency = int((time.perf_counter() - start_req) * 1000)
                src = getattr(rest_result, "_source", "REST")
                logger.debug(f"FASTEST {action_label} executed via {src} in {latency}ms")
            return rest_result

        logger.warning(
            "ORDER_LOOKUP_START %s",
            self._diag_fields(
                action=action_label,
                instrument=instrument,
                client_order_id=client_order_id,
                reason="after_rest_uncertainty",
                elapsed_ms=int((time.perf_counter() - start_req) * 1000),
            ),
        )
        recovered = await self._get_order_by_client_order_id(symbol, client_order_id)
        if recovered:
            latency = int((time.perf_counter() - start_req) * 1000)
            logger.warning(
                "ORDER_LOOKUP_HIT %s",
                self._diag_fields(
                    action=action_label,
                    instrument=instrument,
                    client_order_id=client_order_id,
                    reason="after_rest_uncertainty",
                    status=recovered.status,
                    order_id=recovered.order_id,
                    exchange_update_ms=recovered.exchange_update_time,
                    transact_ms=recovered.transact_time,
                    elapsed_ms=latency,
                ),
            )
            return recovered
        logger.warning(
            "ORDER_LOOKUP_MISS %s",
            self._diag_fields(
                action=action_label,
                instrument=instrument,
                client_order_id=client_order_id,
                reason="after_rest_uncertainty",
                elapsed_ms=int((time.perf_counter() - start_req) * 1000),
            ),
        )

        if rest_result.status == "DUPLICATE":
            return ws_result
        return rest_result

    async def place_limit_order(self, symbol: str, side: str,
                                 price: float, quantity: float) -> OrderResult:
        """Place a limit order via WS first, then recover/fallback safely."""
        client_order_id = "FSNPR" + uuid.uuid4().hex[:15]
        base_params = {
            "symbol": symbol,
            "side": side,
            "type": "LIMIT",
            "timeInForce": "GTC",
            "price": self._format_decimal(price),
            "quantity": self._format_decimal(quantity),
            "newClientOrderId": client_order_id,
        }
        return await self._submit_order_with_fallback(
            base_params,
            action_label="limit order",
        )

    async def place_market_order(
        self,
        symbol: str,
        side: str,
        quantity: float,
        reduce_only: bool = False,
    ) -> OrderResult:
        """Place a market order via direct REST for latency-sensitive spread execution."""
        client_order_id = ("FSNPM" if reduce_only else "FSNPO") + uuid.uuid4().hex[:15]
        base_params = {
            "symbol": str(symbol).upper(),
            "side": side,
            "type": "MARKET",
            "quantity": self._format_decimal(quantity),
            "newClientOrderId": client_order_id,
        }
        if reduce_only:
            base_params["reduceOnly"] = "true"

        start_req = time.perf_counter()
        instrument = f"{self.name}:{str(symbol).upper()}"
        logger.info(
            "ORDER_REST_ONLY_START %s",
            self._diag_fields(
                action="market close" if reduce_only else "market order",
                instrument=instrument,
                client_order_id=client_order_id,
            ),
        )
        rest_result = await self._place_order_rest(
            base_params,
            is_market_close=reduce_only,
            suppress=reduce_only,
        )
        logger.info(
            "ORDER_REST_ONLY_RESULT %s",
            self._diag_fields(
                action="market close" if reduce_only else "market order",
                instrument=instrument,
                client_order_id=client_order_id,
                status=rest_result.status,
                source=getattr(rest_result, "_source", "REST"),
                order_id=rest_result.order_id,
                exchange_update_ms=rest_result.exchange_update_time,
                transact_ms=rest_result.transact_time,
                elapsed_ms=int((time.perf_counter() - start_req) * 1000),
            ),
        )
        if rest_result.status not in ("ERROR", "DUPLICATE"):
            return rest_result
        recovered = await self._get_order_by_client_order_id(str(symbol).upper(), client_order_id)
        return recovered or rest_result


    async def cancel_all_orders(self, symbol: str) -> bool:
        """Cancel all open orders for a symbol via signed REST API."""
        url = f"{REST_BASE}/fapi/v1/allOpenOrders"
        for attempt in range(2):
            params = self._sign({"symbol": symbol})
            try:
                async with self._session_delete(
                    url, params=params, headers=self._auth_headers()
                ) as resp:
                    if resp.status == 200:
                        logger.info(f"Binance all orders cancelled: {symbol}")
                        return True
                    body_text = await resp.text()
                    body = {}
                    try:
                        body = json.loads(body_text)
                    except Exception:
                        pass
                    if body.get("code") == -1021 and attempt == 0:
                        await self._sync_server_time()
                        continue
                    logger.error(f"Binance cancel_all_orders error: {resp.status} {body_text}")
                    return False
            except Exception as e:
                logger.error(f"Binance cancel_all_orders error: {e}")
                return False
        return False

    async def get_order_status(self, symbol: str, order_id: str) -> Optional[OrderResult]:
        """Fetch order status via signed REST API."""
        url = f"{REST_BASE}/fapi/v1/order"
        for attempt in range(2):
            params = self._sign({"symbol": symbol, "orderId": order_id})
            try:
                async with self._session_get(
                    url, params=params, headers=self._auth_headers()
                ) as resp:
                    body_text = await resp.text()
                    if resp.status == 200:
                        data = {}
                        try:
                            data = json.loads(body_text) if body_text else {}
                        except Exception:
                            data = {}
                        avg_price = None
                        if data.get("avgPrice"):
                            try:
                                p = float(data.get("avgPrice", 0))
                                avg_price = p if p > 0 else None
                            except Exception:
                                avg_price = None
                        filled_qty = None
                        if data.get("executedQty"):
                            try:
                                q = float(data.get("executedQty", 0))
                                filled_qty = q if q > 0 else None
                            except Exception:
                                filled_qty = None
                        return OrderResult(
                            order_id=str(data.get("orderId", order_id)),
                            status=data.get("status", "UNKNOWN"),
                            filled_price=avg_price,
                            filled_qty=filled_qty,
                            timestamp=data.get("updateTime", int(time.time() * 1000)),
                        )

                    body = {}
                    try:
                        body = json.loads(body_text) if body_text else {}
                    except Exception:
                        body = {}
                    if body.get("code") == -1021 and attempt == 0:
                        await self._sync_server_time()
                        continue
                    if body.get("code") == -2013:
                        return None
                    logger.error(f"Binance get_order_status error: {resp.status} {body_text}")
                    return None
            except Exception as e:
                logger.error(f"Binance get_order_status error: {e}")
                return None
        return None

    async def get_symbol_exposure(self, symbol: str) -> Optional[dict]:
        """Fetch open orders count and current position quantity for one symbol."""
        if self._rest_is_temporarily_blocked():
            return None
        sym = str(symbol).upper()
        open_orders = 0
        position_qty = 0.0
        entry_price = 0.0

        # Open orders
        open_orders_url = f"{REST_BASE}/fapi/v1/openOrders"
        for attempt in range(2):
            params = self._sign({"symbol": sym})
            try:
                async with self._session_get(
                    open_orders_url, params=params, headers=self._auth_headers()
                ) as resp:
                    body_text = await resp.text()
                    if resp.status == 200:
                        data = []
                        try:
                            data = json.loads(body_text) if body_text else []
                        except Exception:
                            data = []
                        open_orders = len(data) if isinstance(data, list) else 0
                        break

                    body = {}
                    try:
                        body = json.loads(body_text) if body_text else {}
                    except Exception:
                        body = {}
                    if body.get("code") == -1021 and attempt == 0:
                        await self._sync_server_time()
                        continue
                    if resp.status in (418, 429):
                        self._register_rest_rate_limit(body_text)
                    logger.error(f"Binance get_symbol_exposure openOrders error: {resp.status} {body_text}")
                    return None
            except Exception as e:
                logger.error(f"Binance get_symbol_exposure openOrders error: {e}")
                return None

        # Position quantity
        position_url = f"{REST_BASE}/fapi/v2/positionRisk"
        for attempt in range(2):
            params = self._sign({"symbol": sym})
            try:
                async with self._session_get(
                    position_url, params=params, headers=self._auth_headers()
                ) as resp:
                    body_text = await resp.text()
                    if resp.status == 200:
                        data = []
                        try:
                            data = json.loads(body_text) if body_text else []
                        except Exception:
                            data = []
                        row = data[0] if isinstance(data, list) and data else {}
                        raw_amt = row.get("positionAmt", "0")
                        try:
                            position_qty = float(raw_amt)
                        except Exception:
                            position_qty = 0.0
                        try:
                            entry_price = float(row.get("entryPrice", "0"))
                        except Exception:
                            entry_price = 0.0
                        break

                    body = {}
                    try:
                        body = json.loads(body_text) if body_text else {}
                    except Exception:
                        body = {}
                    if body.get("code") == -1021 and attempt == 0:
                        await self._sync_server_time()
                        continue
                    if resp.status in (418, 429):
                        self._register_rest_rate_limit(body_text)
                    logger.error(f"Binance get_symbol_exposure positionRisk error: {resp.status} {body_text}")
                    return None
            except Exception as e:
                logger.error(f"Binance get_symbol_exposure positionRisk error: {e}")
                return None

        return {
            "open_orders_count": open_orders,
            "position_qty": position_qty,
            "entry_price": entry_price,
        }

    async def get_income_history(self, symbol: str, start_time_ms: int, limit: int = 100) -> list[dict]:
        """Fetch income history (REALIZED_PNL, COMMISSION, FUNDING_FEE) for a symbol."""
        if self._rest_is_temporarily_blocked():
            return []
        url = f"{REST_BASE}/fapi/v1/income"
        for attempt in range(2):
            params = self._sign({
                "symbol": str(symbol).upper(),
                "startTime": start_time_ms,
                "limit": limit
            })
            try:
                async with self._session_get(
                    url, params=params, headers=self._auth_headers()
                ) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        return data if isinstance(data, list) else []
                    
                    body_text = await resp.text()
                    body = {}
                    try:
                        body = json.loads(body_text) if body_text else {}
                    except Exception:
                        body = {}
                    if body.get("code") == -1021 and attempt == 0:
                        await self._sync_server_time()
                        continue
                    if resp.status in (418, 429):
                        self._register_rest_rate_limit(body_text)
                    logger.error(f"Binance get_income_history error: {resp.status} {body_text}")
                    return []
            except Exception as e:
                logger.error(f"Binance get_income_history exception: {e}")
                return []
        return []

    async def market_close(self, symbol: str, side: str,
                            quantity: float,
                            suppress_reduceonly_reject_log: bool = False) -> OrderResult:
        """Close position with one logical market order and safe fallback."""
        client_order_id = "FSNPM" + uuid.uuid4().hex[:15]
        base_params = {
            "symbol": symbol,
            "side": side,
            "type": "MARKET",
            "quantity": self._format_decimal(quantity),
            "reduceOnly": "true",
            "newClientOrderId": client_order_id,
        }
        return await self._submit_order_with_fallback(
            base_params,
            is_market_close=True,
            suppress=suppress_reduceonly_reject_log,
            action_label="market close",
        )

    async def emergency_flatten(
        self,
        symbol_quantities: Optional[dict[str, float]] = None,
    ) -> dict:
        """Blind emergency stop: cancel orders and send market close commands."""
        errors = []
        cancelled_symbols = set()
        closed_positions = 0

        target_symbols: dict[str, float] = {}
        for symbol, qty in (symbol_quantities or {}).items():
            if not symbol:
                continue
            safe_qty = abs(float(qty))
            if safe_qty <= 0:
                continue
            key = str(symbol).upper()
            target_symbols[key] = target_symbols.get(key, 0.0) + safe_qty

        async def _cancel_symbol(symbol: str):
            ok = await self.cancel_all_orders(symbol)
            if ok:
                cancelled_symbols.add(symbol)
            else:
                errors.append(f"cancel_all_orders failed: {symbol}")

        async def _close_symbol(symbol: str, qty: float):
            nonlocal closed_positions
            buy_result, sell_result = await asyncio.gather(
                self.market_close(
                    symbol, "BUY", qty, suppress_reduceonly_reject_log=True
                ),
                self.market_close(
                    symbol, "SELL", qty, suppress_reduceonly_reject_log=True
                ),
            )
            if buy_result.status == "NO_POSITION" and sell_result.status == "NO_POSITION":
                return
            if buy_result.status != "ERROR" or sell_result.status != "ERROR":
                closed_positions += 1
            else:
                errors.append(f"market_close failed on both sides: {symbol}")

        if target_symbols:
            await asyncio.gather(*[
                asyncio.gather(
                    _cancel_symbol(symbol),
                    _close_symbol(symbol, qty),
                )
                for symbol, qty in target_symbols.items()
            ])

        return {
            "cancelled_symbols": len(cancelled_symbols),
            "closed_positions": closed_positions,
            "errors": errors,
        }
