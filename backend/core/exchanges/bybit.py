"""Bybit Unified linear perpetual adapter."""

import asyncio
import hashlib
import hmac
import inspect
import json
import logging
import time
import uuid
from decimal import Decimal
from typing import Callable, Optional, Any
from urllib.parse import urlencode

import aiohttp

from core.exchange_base import ExchangeAdapter
from storage.models import FundingRate, OrderBookSnapshot, OrderBookDepthSnapshot, OrderResult

logger = logging.getLogger(__name__)
REST_RECV_WINDOW_MS = 15000
TRADE_WS_RECV_WINDOW_MS = 10000


class BybitAdapter(ExchangeAdapter):
    """Minimal Bybit adapter with market data support and trading stubs."""

    REST_BASE = "https://api.bybit.com"
    WS_PUBLIC_BASE = "wss://stream.bybit.com/v5/public/linear"
    WS_PRIVATE_BASE = "wss://stream.bybit.com/v5/private"
    WS_TRADE_BASE = "wss://stream.bybit.com/v5/trade"
    WS_KEEPALIVE_SECONDS = 10
    WS_MAX_ACTIVE_TIME = "1m"

    def __init__(self):
        super().__init__("bybit")
        self._session: Optional[aiohttp.ClientSession] = None
        self._ws_trade = None
        self._trade_ws_lock = asyncio.Lock()
        self._trade_ws_authenticated = False
        self._trade_ws_keepalive_task: Optional[asyncio.Task] = None
        self._trade_channels: dict[str, dict[str, Any]] = {}
        self._trade_last_symbol: Optional[str] = None
        self._ws_orderbooks: dict[str, aiohttp.ClientWebSocketResponse] = {}
        self._orderbook_tasks: dict[str, asyncio.Task] = {}
        self._ws_orderbook_depths: dict[str, aiohttp.ClientWebSocketResponse] = {}
        self._orderbook_depth_tasks: dict[str, asyncio.Task] = {}
        self._orderbook_depth_books: dict[str, dict[str, dict[float, float]]] = {}
        self._ws_public_trades: dict[str, aiohttp.ClientWebSocketResponse] = {}
        self._public_trade_tasks: dict[str, asyncio.Task] = {}
        self._market_trade_callbacks: dict[str, Callable[[dict], Any]] = {}
        self._ws_private: Optional[aiohttp.ClientWebSocketResponse] = None
        self._private_task: Optional[asyncio.Task] = None
        self._private_connect_lock = asyncio.Lock()
        self._private_ws_lock = asyncio.Lock()
        self._private_ws_keepalive_task: Optional[asyncio.Task] = None
        self._user_data_callbacks: list[Callable[[dict], Any]] = []
        self._seen_private_events: set[tuple] = set()
        self._seen_public_trade_events: set[tuple] = set()
        self._time_offset_ms = 0
        self._last_sync_rtt_ms = 0
        self._last_server_time_ms = 0
        self._time_lock = asyncio.Lock()

    @staticmethod
    def _format_decimal(value: float | str) -> str:
        dec = Decimal(str(value))
        text = format(dec.normalize(), "f")
        if "." in text:
            text = text.rstrip("0").rstrip(".")
        return text or "0"

    async def connect(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        await self._sync_server_time()
        self._connected = True
        logger.info("Bybit adapter connected (HTTP session ready)", extra=self._log_extra())

    async def disconnect(self) -> None:
        for task in self._orderbook_tasks.values():
            task.cancel()
        self._orderbook_tasks.clear()
        for ws in list(self._ws_orderbooks.values()):
            try:
                if not ws.closed:
                    await ws.close()
            except Exception:
                pass
        self._ws_orderbooks.clear()
        for task in self._orderbook_depth_tasks.values():
            task.cancel()
        self._orderbook_depth_tasks.clear()
        for ws in list(self._ws_orderbook_depths.values()):
            try:
                if not ws.closed:
                    await ws.close()
            except Exception:
                pass
        self._ws_orderbook_depths.clear()
        self._orderbook_depth_books.clear()
        for task in self._public_trade_tasks.values():
            task.cancel()
        self._public_trade_tasks.clear()
        for ws in list(self._ws_public_trades.values()):
            try:
                if not ws.closed:
                    await ws.close()
            except Exception:
                pass
        self._ws_public_trades.clear()
        self._market_trade_callbacks.clear()
        if self._private_task:
            self._private_task.cancel()
            self._private_task = None
        if self._private_ws_keepalive_task:
            self._private_ws_keepalive_task.cancel()
            self._private_ws_keepalive_task = None
        if self._ws_private and not self._ws_private.closed:
            await self._ws_private.close()
        self._ws_private = None
        for channel in list(self._trade_channels.values()):
            task = channel.get("keepalive_task")
            if task:
                task.cancel()
                channel["keepalive_task"] = None
            ws = channel.get("ws")
            if ws is not None and not ws.closed:
                try:
                    await ws.close()
                except Exception:
                    pass
            channel["ws"] = None
            channel["authenticated"] = False
        self._trade_channels.clear()
        self._trade_last_symbol = None
        self._ws_trade = None
        self._trade_ws_authenticated = False
        self._trade_ws_keepalive_task = None
        self._trade_ws_lock = asyncio.Lock()
        if self._session and not self._session.closed:
            await self._session.close()
        self._connected = False
        logger.info("Bybit adapter disconnected", extra=self._log_extra())

    @staticmethod
    def _decimal_places(value: str) -> int:
        dec = Decimal(str(value))
        normalized = format(dec.normalize(), "f")
        if "." not in normalized:
            return 0
        return len(normalized.split(".", 1)[1].rstrip("0"))

    def _timestamp_ms(self) -> int:
        return int(time.time() * 1000) + int(self._time_offset_ms)

    def _log_extra(self, timestamp_ms: Optional[int] = None) -> dict:
        effective_ms = timestamp_ms if timestamp_ms is not None else self._timestamp_ms()
        return {"exchange_time_ms": int(effective_ms)}

    @staticmethod
    def _extract_server_time_ms(data: dict) -> int:
        time_data = data.get("result", {}) if isinstance(data, dict) else {}
        server_time_raw = (
            data.get("time")
            or time_data.get("timeNano")
            or time_data.get("timeSecond")
        )
        if isinstance(server_time_raw, str) and server_time_raw.isdigit():
            if len(server_time_raw) > 13:
                return int(server_time_raw[:13])
            if len(server_time_raw) <= 10:
                return int(server_time_raw) * 1000
            return int(server_time_raw)
        if server_time_raw:
            return int(server_time_raw)
        return 0

    @staticmethod
    def _is_timestamp_error(ret_code: Any, ret_msg: str = "") -> bool:
        try:
            code = int(ret_code)
        except Exception:
            code = -1
        msg = str(ret_msg or "").lower()
        return code == 10002 or "timestamp" in msg or "recv_window" in msg

    @staticmethod
    def _is_retryable_trade_ws_error(exc: Exception) -> bool:
        text = str(exc or "").lower()
        return any(
            marker in text
            for marker in (
                "closing transport",
                "closed transport",
                "connection reset",
                "broken pipe",
                "cannot write",
            )
        )

    async def _sync_server_time(self) -> None:
        if self._session is None or self._session.closed:
            return

        async with self._time_lock:
            try:
                local_before_ms = int(time.time() * 1000)
                async with self._session.get(f"{self.REST_BASE}/v5/market/time", timeout=5) as resp:
                    if resp.status != 200:
                        return
                    data = await resp.json()
                    local_after_ms = int(time.time() * 1000)
                server_time_ms = self._extract_server_time_ms(data)
                if server_time_ms:
                    local_midpoint_ms = (local_before_ms + local_after_ms) // 2
                    self._time_offset_ms = server_time_ms - local_midpoint_ms
                    self._last_sync_rtt_ms = max(local_after_ms - local_before_ms, 0)
                    self._last_server_time_ms = server_time_ms
            except Exception:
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

    def _auth_headers(
        self,
        method: str,
        *,
        params: Optional[dict | list[tuple[str, str]]] = None,
        body: Optional[dict] = None,
        recv_window: int = REST_RECV_WINDOW_MS,
    ) -> dict:
        method_upper = str(method).upper()
        timestamp = str(self._timestamp_ms())
        if method_upper == "GET":
            payload_str = urlencode(self._normalize_query_params(params))
        else:
            payload_str = json.dumps(body or {}, separators=(",", ":"))
        to_sign = f"{timestamp}{self._api_key}{recv_window}{payload_str}"
        signature = hmac.new(
            self._api_secret.encode("utf-8"),
            to_sign.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return {
            "X-BAPI-API-KEY": self._api_key,
            "X-BAPI-SIGN": signature,
            "X-BAPI-TIMESTAMP": timestamp,
            "X-BAPI-RECV-WINDOW": str(recv_window),
            "Content-Type": "application/json",
        }

    @staticmethod
    def _normalize_query_params(
        params: Optional[dict | list[tuple[str, str]]],
    ) -> list[tuple[str, str]]:
        if not params:
            return []
        if isinstance(params, dict):
            items = params.items()
        else:
            items = params
        return [
            (str(key), str(value))
            for key, value in items
            if value is not None
        ]

    async def _signed_request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[dict] = None,
        body: Optional[dict] = None,
    ) -> dict:
        if self._session is None or self._session.closed:
            await self.connect()
        url = f"{self.REST_BASE}{path}"
        for attempt in range(2):
            request_params = self._normalize_query_params(params)
            headers = self._auth_headers(method, params=request_params, body=body)
            data = None
            if str(method).upper() != "GET":
                data = json.dumps(body or {}, separators=(",", ":"))
                request_params = None
            async with self._session.request(
                str(method).upper(),
                url,
                params=request_params,
                data=data,
                headers=headers,
            ) as resp:
                payload = await resp.json()
            if self._is_timestamp_error(payload.get("retCode"), payload.get("retMsg", "")) and attempt == 0:
                logger.warning(
                    "Bybit REST timestamp rejected for %s %s: retCode=%s retMsg=%s; resyncing and retrying",
                    str(method).upper(),
                    path,
                    payload.get("retCode"),
                    payload.get("retMsg"),
                )
                await self._sync_server_time()
                continue
            return payload
        return {
            "retCode": 10002,
            "retMsg": "invalid request, please check your server timestamp or recv_window param",
        }

    @staticmethod
    def _settle_currency_for_symbol(symbol: str) -> str:
        sym = str(symbol or "").upper()
        if sym.endswith("USDT"):
            return "USDT"
        if sym.endswith("USDC"):
            return "USDC"
        return ""

    def _ws_url(self, base_url: str) -> str:
        separator = "&" if "?" in base_url else "?"
        return f"{base_url}{separator}max_active_time={self.WS_MAX_ACTIVE_TIME}"

    def _trade_symbol_key(self, symbol: Optional[str]) -> str:
        key = str(symbol or self._trade_last_symbol or "").upper()
        return key or "__DEFAULT__"

    def _trade_channel(self, symbol: Optional[str]) -> dict[str, Any]:
        key = self._trade_symbol_key(symbol)
        channel = self._trade_channels.get(key)
        if channel is None:
            channel = {
                "ws": None,
                "lock": asyncio.Lock(),
                "authenticated": False,
                "keepalive_task": None,
            }
            self._trade_channels[key] = channel
        self._trade_last_symbol = key
        return channel

    def _sync_trade_channel_compat(self, symbol: Optional[str]) -> None:
        channel = self._trade_channel(symbol)
        self._ws_trade = channel.get("ws")
        self._trade_ws_lock = channel.get("lock")
        self._trade_ws_authenticated = bool(channel.get("authenticated"))
        self._trade_ws_keepalive_task = channel.get("keepalive_task")

    def _start_trade_ws_keepalive(self, symbol: str, ws: aiohttp.ClientWebSocketResponse) -> None:
        channel = self._trade_channel(symbol)
        keepalive_task = channel.get("keepalive_task")
        if keepalive_task and not keepalive_task.done():
            return

        async def _keepalive() -> None:
            try:
                while channel.get("ws") is ws and not ws.closed:
                    async with channel["lock"]:
                        if channel.get("ws") is not ws or ws.closed or not channel.get("authenticated"):
                            return
                        await ws.send_json({"op": "ping"})
                    await asyncio.sleep(self.WS_KEEPALIVE_SECONDS)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if channel.get("ws") is ws:
                    logger.warning(
                        "Bybit trade WS keepalive failed: %s; resetting trade socket",
                        exc,
                    )
                    await self._reset_trade_ws(symbol)

        channel["keepalive_task"] = asyncio.create_task(_keepalive())
        self._sync_trade_channel_compat(symbol)

    def _start_private_ws_keepalive(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        if self._private_ws_keepalive_task and not self._private_ws_keepalive_task.done():
            return

        async def _keepalive() -> None:
            try:
                while self._ws_private is ws and not ws.closed:
                    async with self._private_ws_lock:
                        if self._ws_private is not ws or ws.closed:
                            return
                        await ws.send_json({"op": "ping"})
                    await asyncio.sleep(self.WS_KEEPALIVE_SECONDS)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._ws_private is ws:
                    logger.warning(
                        "Bybit private WS keepalive failed: %s; closing private socket",
                        exc,
                    )
                    try:
                        await ws.close()
                    except Exception:
                        pass
                    self._ws_private = None

        self._private_ws_keepalive_task = asyncio.create_task(_keepalive())

    async def _ensure_private_ws(self) -> None:
        if not self.has_credentials:
            return
        if self._session is None or self._session.closed:
            await self.connect()

        async with self._private_connect_lock:
            if (
                self._ws_private
                and not self._ws_private.closed
                and self._private_task
                and not self._private_task.done()
            ):
                return

            if self._private_task and self._private_task.done():
                self._private_task = None
            if self._ws_private and self._ws_private.closed:
                self._ws_private = None

            expires = self._timestamp_ms() + 1000
            signature = hmac.new(
                self._api_secret.encode("utf-8"),
                f"GET/realtime{expires}".encode("utf-8"),
                hashlib.sha256,
            ).hexdigest()
            ws = await self._session.ws_connect(self._ws_url(self.WS_PRIVATE_BASE))
            logger.info("Bybit private WS connected", extra=self._log_extra())

            async with self._private_ws_lock:
                await ws.send_json({
                    "op": "auth",
                    "args": [self._api_key, expires, signature],
                })
            try:
                await ws.receive_json()
            except Exception:
                pass
            async with self._private_ws_lock:
                await ws.send_json({
                    "op": "subscribe",
                    "args": ["order.linear", "execution.fast.linear"],
                })

            self._ws_private = ws
            self._start_private_ws_keepalive(ws)

            async def _listen_private(local_ws: aiohttp.ClientWebSocketResponse):
                try:
                    async for msg in local_ws:
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            continue
                        data = json.loads(msg.data)
                        await self._handle_private_ws_message(data)
                except asyncio.CancelledError:
                    pass
                except Exception as e:
                    logger.error(f"Bybit private WS error: {e}")
                finally:
                    if self._ws_private is local_ws:
                        self._ws_private = None
                    if self._private_task is asyncio.current_task():
                        self._private_task = None
                    if local_ws and not local_ws.closed:
                        await local_ws.close()

            self._private_task = asyncio.create_task(_listen_private(ws))

    async def _ensure_trade_ws(self, symbol: Optional[str] = None) -> None:
        channel = self._trade_channel(symbol)
        ws = channel.get("ws")
        if ws is not None and not ws.closed:
            self._sync_trade_channel_compat(symbol)
            return
        if self._session is None or self._session.closed:
            await self.connect()
        channel["ws"] = await self._session.ws_connect(self._ws_url(self.WS_TRADE_BASE))
        channel["authenticated"] = False
        self._sync_trade_channel_compat(symbol)
        logger.info("Bybit trade WS connected", extra=self._log_extra())

    async def _reset_trade_ws(self, symbol: Optional[str] = None) -> None:
        key = self._trade_symbol_key(symbol)
        channel = self._trade_channels.get(key)
        if channel is None:
            if key == self._trade_last_symbol:
                self._ws_trade = None
                self._trade_ws_authenticated = False
                self._trade_ws_keepalive_task = None
            return
        ws = channel.get("ws")
        channel["ws"] = None
        channel["authenticated"] = False
        task = channel.get("keepalive_task")
        channel["keepalive_task"] = None
        if task:
            task.cancel()
        if ws is not None and not ws.closed:
            try:
                await ws.close()
            except Exception:
                pass
        self._sync_trade_channel_compat(symbol)

    async def _authenticate_trade_ws(self, symbol: Optional[str] = None) -> None:
        channel = self._trade_channel(symbol)
        if channel.get("authenticated"):
            self._sync_trade_channel_compat(symbol)
            return
        await self._ensure_trade_ws(symbol)
        ws = channel.get("ws")
        expires = self._timestamp_ms() + 1000
        signature = hmac.new(
            self._api_secret.encode("utf-8"),
            f"GET/realtime{expires}".encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        await ws.send_json({
            "op": "auth",
            "args": [self._api_key, expires, signature],
        })
        while True:
            message = await ws.receive_json()
            if str(message.get("op", "")) != "auth":
                continue
            ret_code_raw = message.get("retCode", -1)
            ret_code = int(ret_code_raw if ret_code_raw is not None else -1)
            if ret_code not in (0, 20001):
                raise RuntimeError(
                    f"Bybit trade WS auth failed: {ret_code} {message.get('retMsg', '')}"
                )
            channel["authenticated"] = True
            self._sync_trade_channel_compat(symbol)
            self._start_trade_ws_keepalive(self._trade_symbol_key(symbol), ws)
            return

    async def _ensure_authenticated_trade_ws(self, symbol: Optional[str] = None) -> None:
        for attempt in range(3):
            try:
                await self._ensure_trade_ws(symbol)
                await self._authenticate_trade_ws(symbol)
                return
            except Exception as exc:
                if self._is_retryable_trade_ws_error(exc) and attempt < 2:
                    logger.warning(
                        "Bybit trade WS auth transport error: %s; reconnecting and retrying",
                        exc,
                    )
                    await self._reset_trade_ws(symbol)
                    continue
                raise

    async def _trade_ws_request(self, op: str, args: list[dict], symbol: Optional[str] = None) -> dict:
        request_symbol = self._trade_symbol_key(
            symbol or (args[0].get("symbol") if args else None)
        )
        channel = self._trade_channel(request_symbol)
        async with channel["lock"]:
            for attempt in range(3):
                try:
                    await self._ensure_authenticated_trade_ws(request_symbol)
                    req_id = str(uuid.uuid4())
                    req = {
                        "reqId": req_id,
                        "op": op,
                        "args": args,
                        "header": {
                            "X-BAPI-TIMESTAMP": str(self._timestamp_ms()),
                            "X-BAPI-RECV-WINDOW": str(TRADE_WS_RECV_WINDOW_MS),
                        },
                    }
                    ws = channel.get("ws")
                    await ws.send_json(req)

                    while True:
                        msg = await ws.receive_json()
                        if str(msg.get("op", "")) == "auth":
                            continue
                        if msg.get("reqId") != req_id:
                            continue
                        if self._is_timestamp_error(msg.get("retCode"), msg.get("retMsg", "")) and attempt < 2:
                            logger.warning(
                                "Bybit trade WS timestamp rejected for op=%s: retCode=%s retMsg=%s; resyncing and retrying",
                                op,
                                msg.get("retCode"),
                                msg.get("retMsg"),
                            )
                            await self._sync_server_time()
                            break
                        return msg
                except Exception as exc:
                    if self._is_retryable_trade_ws_error(exc) and attempt < 2:
                        logger.warning(
                            "Bybit trade WS transport error for op=%s: %s; reconnecting and retrying",
                            op,
                            exc,
                        )
                        await self._reset_trade_ws(request_symbol)
                        continue
                    raise
            return {
                "retCode": 10002,
                "retMsg": "invalid request, please check your server timestamp or recv_window param",
            }

    @staticmethod
    def _is_no_position_error(ret_code: int, ret_msg: str) -> bool:
        msg = str(ret_msg or "").lower()
        return ret_code in {110017, 110025} or (
            "reduce-only" in msg or "position" in msg
        )

    async def get_funding_rates(self) -> list[FundingRate]:
        if self._session is None or self._session.closed:
            await self.connect()

        url = f"{self.REST_BASE}/v5/market/tickers"
        params = {"category": "linear"}
        try:
            async with self._session.get(url, params=params) as resp:
                data = await resp.json()
            if data.get("retCode") != 0:
                return []

            rates: list[FundingRate] = []
            now_ms = int(time.time() * 1000)
            for item in data.get("result", {}).get("list", []):
                try:
                    rate = float(item.get("fundingRate", 0) or 0)
                except Exception:
                    continue
                if rate >= 0:
                    continue
                rates.append(FundingRate(
                    symbol=str(item.get("symbol", "")).upper(),
                    exchange="bybit",
                    rate=rate,
                    next_funding_time=int(item.get("nextFundingTime", 0) or 0),
                    mark_price=float(item.get("markPrice", 0) or 0),
                    timestamp=now_ms,
                ))
            return rates
        except Exception as e:
            logger.warning(f"Bybit get_funding_rates network warning: {e}")
            return []

    async def get_mark_price(self, symbol: str) -> Optional[float]:
        if self._session is None or self._session.closed:
            await self.connect()

        url = f"{self.REST_BASE}/v5/market/tickers"
        params = {"category": "linear", "symbol": str(symbol).upper()}
        try:
            async with self._session.get(url, params=params) as resp:
                data = await resp.json()
            if data.get("retCode") != 0:
                return None
            rows = data.get("result", {}).get("list", [])
            if not rows:
                return None
            return float(rows[0].get("markPrice", 0) or 0)
        except Exception as e:
            logger.error(f"Bybit get_mark_price error: {e}")
            return None

    async def get_market_tickers(self) -> list[dict]:
        if self._session is None or self._session.closed:
            await self.connect()

        url = f"{self.REST_BASE}/v5/market/tickers"
        params = {"category": "linear"}
        try:
            async with self._session.get(url, params=params) as resp:
                data = await resp.json()
            if data.get("retCode") != 0:
                return []

            now_ms = int(time.time() * 1000)
            snapshots = []
            for item in data.get("result", {}).get("list", []):
                symbol = str(item.get("symbol", "")).upper()
                if not symbol:
                    continue
                try:
                    funding_rate = item.get("fundingRate")
                    snapshots.append(
                        {
                            "symbol": symbol,
                            "last": float(item.get("lastPrice", 0) or 0),
                            "bid": float(item.get("bid1Price", 0) or 0),
                            "ask": float(item.get("ask1Price", 0) or 0),
                            "timestamp": now_ms,
                            "funding_rate": (
                                float(funding_rate) if funding_rate not in (None, "") else None
                            ),
                        }
                    )
                except Exception:
                    continue
            return snapshots
        except Exception as e:
            logger.warning(f"Bybit get_market_tickers network warning: {e}")
            return []

    async def get_kline_history(
        self,
        symbol: str,
        interval: str,
        start_time_ms: int,
        end_time_ms: int | None = None,
        limit: int = 1000,
    ) -> list[dict]:
        """Get public linear kline history for chart backfill."""
        if self._session is None or self._session.closed:
            await self.connect()

        url = f"{self.REST_BASE}/v5/market/kline"
        params = {
            "category": "linear",
            "symbol": str(symbol).upper(),
            "interval": interval,
            "start": int(start_time_ms),
            "limit": int(limit),
        }
        if end_time_ms is not None:
            params["end"] = int(end_time_ms)

        try:
            async with self._session.get(url, params=params) as resp:
                data = await resp.json()
            if data.get("retCode") != 0:
                logger.error(f"Bybit get_kline_history error: {data.get('retCode')}")
                return []
            rows = []
            for item in data.get("result", {}).get("list", []):
                rows.append(
                    {
                        "startTime": str(item[0]),
                        "openPrice": item[1],
                        "highPrice": item[2],
                        "lowPrice": item[3],
                        "closePrice": item[4],
                        "volume": item[5],
                    }
                )
            return rows
        except Exception as e:
            logger.warning(f"Bybit get_kline_history network warning: {e}")
            return []

    async def get_exchange_info(self, symbol: str) -> dict:
        if self._session is None or self._session.closed:
            await self.connect()

        url = f"{self.REST_BASE}/v5/market/instruments-info"
        params = {"category": "linear", "symbol": str(symbol).upper()}
        try:
            async with self._session.get(url, params=params) as resp:
                data = await resp.json()
            if data.get("retCode") != 0:
                return {}

            rows = data.get("result", {}).get("list", [])
            if not rows:
                return {}
            row = rows[0]
            tick_size = str(row.get("priceFilter", {}).get("tickSize", "0.01"))
            qty_step = str(row.get("lotSizeFilter", {}).get("qtyStep", "0.001"))
            return {
                "symbol": str(row.get("symbol", symbol)).upper(),
                "tick_size": float(tick_size),
                "step_size": float(qty_step),
                "price_precision": int(row.get("priceScale", self._decimal_places(tick_size)) or 0),
                "quantity_precision": self._decimal_places(qty_step),
                "min_qty": float(row.get("lotSizeFilter", {}).get("minOrderQty", 0) or 0),
            }
        except Exception as e:
            logger.error(f"Bybit get_exchange_info error: {e}")
            return {}

    async def set_leverage(self, symbol: str, leverage: int) -> bool:
        if not (self.has_credentials and symbol and leverage >= 1):
            return False
        payload = {
            "category": "linear",
            "symbol": str(symbol).upper(),
            "buyLeverage": str(leverage),
            "sellLeverage": str(leverage),
        }
        data = await self._signed_request("POST", "/v5/position/set-leverage", body=payload)
        ret_code_raw = data.get("retCode", -1)
        ret_code = int(ret_code_raw if ret_code_raw is not None else -1)
        ret_msg = str(data.get("retMsg", "") or "")
        if ret_code == 0:
            return True
        if ret_code == 110043:
            logger.info(
                "Bybit leverage unchanged: %s = %sx (retCode=%s retMsg=%s)",
                str(symbol).upper(),
                leverage,
                ret_code,
                ret_msg,
            )
            return True
        logger.error(
            "Bybit set_leverage failed: %s = %sx (retCode=%s retMsg=%s)",
            str(symbol).upper(),
            leverage,
            ret_code,
            ret_msg,
        )
        return False

    async def set_margin_type(self, symbol: str, margin_type: str) -> bool:
        if not (self.has_credentials and symbol and margin_type):
            return False
        payload = {
            "category": "linear",
            "symbol": str(symbol).upper(),
            "mode": 0,
        }
        data = await self._signed_request("POST", "/v5/position/switch-mode", body=payload)
        return data.get("retCode") == 0

    async def connect_orderbook(
        self,
        symbol: str,
        callback: Callable[[OrderBookSnapshot], Any],
        on_disconnect: Callable[[], Any] | None = None,
    ) -> None:
        sym = str(symbol).upper()
        if sym in self._orderbook_tasks:
            await self.disconnect_orderbook(sym)
        if self._session is None or self._session.closed:
            await self.connect()

        async def _listen():
            ws = None
            was_cancelled = False
            try:
                ws = await self._session.ws_connect(self.WS_PUBLIC_BASE)
                self._ws_orderbooks[sym] = ws
                logger.info(f"Bybit orderbook WS connected: {sym}", extra=self._log_extra())
                await ws.send_json({
                    "op": "subscribe",
                    "args": [f"orderbook.1.{sym}"],
                })
                async for msg in ws:
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        continue
                    data = json.loads(msg.data)
                    payload = data.get("data", {})
                    bids = payload.get("b", []) if isinstance(payload, dict) else []
                    asks = payload.get("a", []) if isinstance(payload, dict) else []
                    if not bids or not asks:
                        continue
                    snapshot = OrderBookSnapshot(
                        best_bid=float(bids[0][0]),
                        best_bid_qty=float(bids[0][1]),
                        best_ask=float(asks[0][0]),
                        best_ask_qty=float(asks[0][1]),
                        timestamp=int(data.get("ts", self._timestamp_ms()) or self._timestamp_ms()),
                    )
                    await callback(snapshot)
            except asyncio.CancelledError:
                was_cancelled = True
                raise
            except Exception as e:
                logger.error(f"Bybit orderbook WS error ({sym}): {e}")
            finally:
                self._ws_orderbooks.pop(sym, None)
                if ws and not ws.closed:
                    await ws.close()
                if not was_cancelled and on_disconnect:
                    result = on_disconnect()
                    if inspect.isawaitable(result):
                        await result

        self._orderbook_tasks[sym] = asyncio.create_task(_listen())

    async def disconnect_orderbook(self, symbol: str) -> None:
        sym = str(symbol).upper()
        task = self._orderbook_tasks.pop(sym, None)
        if task:
            task.cancel()
        ws = self._ws_orderbooks.pop(sym, None)
        if ws and not ws.closed:
            await ws.close()

    @staticmethod
    def _apply_depth_side(
        book_side: dict[float, float],
        levels: list,
    ) -> None:
        for raw_level in levels or []:
            if len(raw_level) < 2:
                continue
            price = float(raw_level[0])
            qty = float(raw_level[1])
            if qty <= 0:
                book_side.pop(price, None)
            else:
                book_side[price] = qty

    @staticmethod
    def _sorted_depth_levels(
        book_side: dict[float, float],
        *,
        reverse: bool,
        depth: int,
    ) -> list[tuple[float, float]]:
        return [
            (price, qty)
            for price, qty in sorted(book_side.items(), reverse=reverse)[:depth]
            if qty > 0
        ]

    async def connect_orderbook_depth(
        self,
        symbol: str,
        callback: Callable[[OrderBookDepthSnapshot], Any],
        depth: int = 50,
        on_disconnect: Callable[[], Any] | None = None,
    ) -> None:
        sym = str(symbol).upper()
        channel_key = f"{sym}:{int(depth)}"
        if channel_key in self._orderbook_depth_tasks:
            await self.disconnect_orderbook_depth(sym, depth=depth)
        if self._session is None or self._session.closed:
            await self.connect()

        self._orderbook_depth_books[channel_key] = {"bids": {}, "asks": {}}
        topic = f"orderbook.{int(depth)}.{sym}"

        async def _listen():
            ws = None
            was_cancelled = False
            try:
                ws = await self._session.ws_connect(self.WS_PUBLIC_BASE)
                self._ws_orderbook_depths[channel_key] = ws
                logger.info(
                    f"Bybit orderbook depth WS connected: {topic}",
                    extra=self._log_extra(),
                )
                await ws.send_json({
                    "op": "subscribe",
                    "args": [topic],
                })
                async for msg in ws:
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        continue
                    data = json.loads(msg.data)
                    if str(data.get("topic", "")) != topic:
                        continue
                    payload = data.get("data", {})
                    if not isinstance(payload, dict):
                        continue
                    book = self._orderbook_depth_books[channel_key]
                    event_type = str(data.get("type", "delta"))
                    if event_type == "snapshot":
                        book["bids"] = {}
                        book["asks"] = {}
                    self._apply_depth_side(book["bids"], payload.get("b", []))
                    self._apply_depth_side(book["asks"], payload.get("a", []))
                    bids = self._sorted_depth_levels(
                        book["bids"],
                        reverse=True,
                        depth=int(depth),
                    )
                    asks = self._sorted_depth_levels(
                        book["asks"],
                        reverse=False,
                        depth=int(depth),
                    )
                    if not bids or not asks:
                        continue
                    snapshot = OrderBookDepthSnapshot(
                        symbol=sym,
                        bids=bids,
                        asks=asks,
                        timestamp=int(data.get("ts", self._timestamp_ms()) or self._timestamp_ms()),
                        depth=int(depth),
                    )
                    result = callback(snapshot)
                    if inspect.isawaitable(result):
                        await result
            except asyncio.CancelledError:
                was_cancelled = True
                raise
            except Exception as e:
                logger.error(f"Bybit orderbook depth WS error ({topic}): {e}")
            finally:
                self._ws_orderbook_depths.pop(channel_key, None)
                self._orderbook_depth_books.pop(channel_key, None)
                if ws and not ws.closed:
                    await ws.close()
                if not was_cancelled and on_disconnect:
                    result = on_disconnect()
                    if inspect.isawaitable(result):
                        await result

        self._orderbook_depth_tasks[channel_key] = asyncio.create_task(_listen())

    async def disconnect_orderbook_depth(self, symbol: str, depth: int = 50) -> None:
        sym = str(symbol).upper()
        channel_key = f"{sym}:{int(depth)}"
        task = self._orderbook_depth_tasks.pop(channel_key, None)
        if task:
            task.cancel()
        ws = self._ws_orderbook_depths.pop(channel_key, None)
        if ws and not ws.closed:
            await ws.close()
        self._orderbook_depth_books.pop(channel_key, None)

    async def connect_user_data(self, callback: Callable[[dict], Any]) -> None:
        if callback not in self._user_data_callbacks:
            self._user_data_callbacks.append(callback)
        await self._ensure_private_ws()

    async def prepare_trading_channel(self, symbol: str) -> None:
        if not self.has_credentials:
            return
        await self._sync_server_time()
        channel = self._trade_channel(symbol)
        async with channel["lock"]:
            await self._ensure_authenticated_trade_ws(symbol)

    async def connect_market_trades(
        self,
        symbol: str,
        callback: Callable[[dict], Any],
        on_disconnect: Callable[[], Any] | None = None,
    ) -> None:
        sym = str(symbol).upper()
        if sym in self._public_trade_tasks:
            await self.disconnect_market_trades(sym)
        if self._session is None or self._session.closed:
            await self.connect()
        self._market_trade_callbacks[sym] = callback

        async def _listen():
            ws = None
            was_cancelled = False
            try:
                ws = await self._session.ws_connect(self.WS_PUBLIC_BASE)
                self._ws_public_trades[sym] = ws
                logger.info(f"Bybit public trade WS connected: {sym}", extra=self._log_extra())
                await ws.send_json({
                    "op": "subscribe",
                    "args": [f"publicTrade.{sym}"],
                })
                async for msg in ws:
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        continue
                    data = json.loads(msg.data)
                    if str(data.get("topic", "")) != f"publicTrade.{sym}":
                        continue
                    for row in data.get("data", []) or []:
                        trade_id = str(row.get("i", ""))
                        trade_ts = int(row.get("T", 0) or 0)
                        price = float(row.get("p", 0) or 0)
                        quantity = float(row.get("v", row.get("q", 0)) or 0)
                        dedup_key = (sym, trade_id, trade_ts, price)
                        if dedup_key in self._seen_public_trade_events:
                            continue
                        self._seen_public_trade_events.add(dedup_key)
                        await callback({
                            "symbol": sym,
                            "price": price,
                            "quantity": quantity,
                            "timestamp": trade_ts,
                            "side": str(row.get("S", "")),
                        })
            except asyncio.CancelledError:
                was_cancelled = True
                raise
            except Exception as e:
                logger.error(f"Bybit public trade WS error ({sym}): {e}")
            finally:
                self._ws_public_trades.pop(sym, None)
                if ws and not ws.closed:
                    await ws.close()
                if not was_cancelled and on_disconnect:
                    result = on_disconnect()
                    if inspect.isawaitable(result):
                        await result

        self._public_trade_tasks[sym] = asyncio.create_task(_listen())

    async def disconnect_market_trades(self, symbol: str) -> None:
        sym = str(symbol).upper()
        task = self._public_trade_tasks.pop(sym, None)
        if task:
            task.cancel()
        ws = self._ws_public_trades.pop(sym, None)
        if ws and not ws.closed:
            await ws.close()
        self._market_trade_callbacks.pop(sym, None)

    async def disconnect_user_data(self, callback: Optional[Callable] = None) -> None:
        if callback in self._user_data_callbacks:
            self._user_data_callbacks.remove(callback)
        elif callback is None:
            self._user_data_callbacks.clear()
        if self._user_data_callbacks:
            return
        if self._private_task:
            self._private_task.cancel()
            self._private_task = None
        if self._private_ws_keepalive_task:
            self._private_ws_keepalive_task.cancel()
            self._private_ws_keepalive_task = None
        if self._ws_private and not self._ws_private.closed:
            await self._ws_private.close()
        self._ws_private = None

    @staticmethod
    def _normalize_order_status(status: str) -> str:
        mapping = {
            "Filled": "FILLED",
            "PartiallyFilled": "PARTIALLY_FILLED",
            "Cancelled": "CANCELED",
            "Rejected": "REJECTED",
            "New": "NEW",
            "Untriggered": "NEW",
        }
        return mapping.get(str(status or ""), str(status or "").upper())

    async def _emit_user_event(self, payload: dict) -> None:
        for callback in list(self._user_data_callbacks):
            await callback(payload)

    async def _handle_private_ws_message(self, message: dict) -> None:
        topic = str(message.get("topic", ""))
        rows = message.get("data", []) or []
        if not isinstance(rows, list):
            return

        for row in rows:
            normalized = None
            dedup_key = None

            if topic == "execution.fast.linear":
                symbol = str(row.get("symbol", "")).upper()
                order_id = str(row.get("orderId", ""))
                client_order_id = str(row.get("orderLinkId", ""))
                exec_time = int(row.get("execTime", 0) or 0)
                exec_qty = str(row.get("execQty", "0"))
                dedup_key = ("exec", order_id, exec_time, exec_qty)
                normalized = {
                    "e": "ORDER_TRADE_UPDATE",
                    "E": exec_time,
                    "o": {
                        "s": symbol,
                        "i": order_id,
                        "c": client_order_id,
                        "X": "FILLED",
                        "ap": str(row.get("execPrice", "0")),
                        "z": exec_qty,
                        "T": exec_time,
                    },
                }
            elif topic == "order.linear":
                symbol = str(row.get("symbol", "")).upper()
                order_id = str(row.get("orderId", ""))
                client_order_id = str(row.get("orderLinkId", ""))
                status = self._normalize_order_status(row.get("orderStatus", ""))
                updated_time = int(row.get("updatedTime", 0) or 0)
                exec_qty = str(row.get("cumExecQty", "0"))
                dedup_key = ("order", order_id, status, updated_time, exec_qty)
                normalized = {
                    "e": "ORDER_TRADE_UPDATE",
                    "E": updated_time,
                    "o": {
                        "s": symbol,
                        "i": order_id,
                        "c": client_order_id,
                        "X": status,
                        "ap": str(row.get("avgPrice", "0")),
                        "z": exec_qty,
                        "T": updated_time,
                    },
                }

            if not normalized or not dedup_key:
                continue
            if dedup_key in self._seen_private_events:
                continue
            self._seen_private_events.add(dedup_key)
            await self._emit_user_event(normalized)

    async def place_limit_order(
        self,
        symbol: str,
        side: str,
        price: float,
        quantity: float,
        time_in_force: str = "GTC",
        reduce_only: bool = False,
    ) -> OrderResult:
        side_text = str(side).upper()
        tif = str(time_in_force or "GTC").upper()
        payload = {
            "category": "linear",
            "symbol": str(symbol).upper(),
            "side": "Sell" if side_text == "SELL" else "Buy",
            "orderType": "Limit",
            "timeInForce": tif,
            "price": self._format_decimal(price),
            "qty": self._format_decimal(quantity),
            "orderLinkId": ("FSNPT" if reduce_only else "FSNPR") + uuid.uuid4().hex[:18],
        }
        if reduce_only:
            payload["reduceOnly"] = True
        data = await self._trade_ws_request(
            "order.create",
            [payload],
            symbol=str(symbol).upper(),
        )
        if data.get("retCode") == 0:
            order_data = data.get("data", {})
            result = OrderResult(
                order_id=str(order_data.get("orderId", "")),
                status="NEW",
                client_order_id=order_data.get("orderLinkId") or payload["orderLinkId"],
            )
            result._source = "WS"
            return result
        result = OrderResult(order_id="", status="ERROR")
        result._source = "WS"
        return result

    async def place_ioc_limit_order(
        self,
        symbol: str,
        side: str,
        price: float,
        quantity: float,
    ) -> OrderResult:
        return await self.place_limit_order(
            symbol=symbol,
            side=side,
            price=price,
            quantity=quantity,
            time_in_force="IOC",
        )

    async def place_market_order(
        self,
        symbol: str,
        side: str,
        quantity: float,
        reduce_only: bool = False,
    ) -> OrderResult:
        side_text = str(side).upper()
        payload = {
            "category": "linear",
            "symbol": str(symbol).upper(),
            "side": "Sell" if side_text == "SELL" else "Buy",
            "orderType": "Market",
            "qty": self._format_decimal(quantity),
            "orderLinkId": ("FSNPM" if reduce_only else "FSNPO") + uuid.uuid4().hex[:18],
        }
        if reduce_only:
            payload["reduceOnly"] = True
        data = await self._trade_ws_request(
            "order.create",
            [payload],
            symbol=str(symbol).upper(),
        )
        if data.get("retCode") == 0:
            order_data = data.get("data", {})
            result = OrderResult(
                order_id=str(order_data.get("orderId", "")),
                status="NEW",
                client_order_id=order_data.get("orderLinkId") or payload["orderLinkId"],
            )
            result._source = "WS"
            return result
        ret_code_raw = data.get("retCode", -1)
        ret_code = int(ret_code_raw if ret_code_raw is not None else -1)
        ret_msg = str(data.get("retMsg", ""))
        if reduce_only and self._is_no_position_error(ret_code, ret_msg):
            result = OrderResult(order_id="", status="NO_POSITION")
            result._source = "WS"
            return result
        result = OrderResult(order_id="", status="ERROR")
        result._source = "WS"
        return result

    async def cancel_all_orders(self, symbol: str) -> bool:
        if not (self.has_credentials and symbol):
            return False
        payload = {
            "category": "linear",
            "symbol": str(symbol).upper(),
        }
        data = await self._signed_request("POST", "/v5/order/cancel-all", body=payload)
        return data.get("retCode") == 0

    async def get_order_status(self, symbol: str, order_id: str) -> Optional[OrderResult]:
        if not (self.has_credentials and symbol and order_id):
            return None
        params = {
            "category": "linear",
            "symbol": str(symbol).upper(),
            "orderId": str(order_id),
        }
        data = await self._signed_request("GET", "/v5/order/realtime", params=params)
        if data.get("retCode") != 0:
            return None
        rows = data.get("result", {}).get("list", []) or []
        if not rows:
            return None
        row = rows[0]
        filled_price = row.get("avgPrice")
        filled_qty = row.get("cumExecQty")
        return OrderResult(
            order_id=str(row.get("orderId", order_id)),
            status=self._normalize_order_status(row.get("orderStatus", "")),
            filled_price=float(filled_price) if filled_price not in (None, "", "0") else None,
            filled_qty=float(filled_qty) if filled_qty not in (None, "", "0") else None,
            timestamp=int(row.get("updatedTime", self._timestamp_ms()) or self._timestamp_ms()),
            client_order_id=row.get("orderLinkId"),
            exchange_update_time=int(row.get("updatedTime", 0) or 0),
            transact_time=int(row.get("updatedTime", 0) or 0),
        )

    async def get_symbol_exposure(self, symbol: str) -> Optional[dict]:
        if not (self.has_credentials and symbol):
            return None
        sym = str(symbol).upper()
        open_orders_resp = await self._signed_request(
            "GET",
            "/v5/order/realtime",
            params={"category": "linear", "symbol": sym},
        )
        if open_orders_resp.get("retCode") != 0:
            return None
        open_orders = len(open_orders_resp.get("result", {}).get("list", []) or [])

        position_resp = await self._signed_request(
            "GET",
            "/v5/position/list",
            params={"category": "linear", "symbol": sym},
        )
        if position_resp.get("retCode") != 0:
            return None
        rows = position_resp.get("result", {}).get("list", []) or []
        position_qty = 0.0
        entry_price = 0.0
        for row in rows:
            if str(row.get("symbol", "")).upper() != sym:
                continue
            try:
                size = float(row.get("size", 0) or 0)
            except Exception:
                size = 0.0
            side = str(row.get("side", "")).lower()
            if side == "sell":
                position_qty -= size
            elif side == "buy":
                position_qty += size
            
            try:
                entry_price = float(row.get("avgPrice", 0) or 0)
            except Exception:
                pass

        return {
            "open_orders": open_orders,
            "position_qty": position_qty,
            "entry_price": entry_price,
        }

    async def market_close(
        self,
        symbol: str,
        side: str,
        quantity: float,
        suppress_reduceonly_reject_log: bool = False,
    ) -> OrderResult:
        side_text = str(side).upper()
        payload = {
            "category": "linear",
            "symbol": str(symbol).upper(),
            "side": "Sell" if side_text == "SELL" else "Buy",
            "orderType": "Market",
            "qty": self._format_decimal(quantity),
            "reduceOnly": True,
            "orderLinkId": "FSNPM" + uuid.uuid4().hex[:18],
        }
        data = await self._trade_ws_request(
            "order.create",
            [payload],
            symbol=str(symbol).upper(),
        )
        ret_code_raw = data.get("retCode", -1)
        ret_code = int(ret_code_raw if ret_code_raw is not None else -1)
        ret_msg = str(data.get("retMsg", ""))
        if data.get("retCode") == 0:
            order_data = data.get("data", {})
            result = OrderResult(
                order_id=str(order_data.get("orderId", "")),
                status="NEW",
                client_order_id=order_data.get("orderLinkId") or payload["orderLinkId"],
            )
            result._source = "WS"
            return result
        if self._is_no_position_error(ret_code, ret_msg):
            result = OrderResult(order_id="", status="NO_POSITION")
            result._source = "WS"
            return result
        result = OrderResult(order_id="", status="ERROR")
        result._source = "WS"
        return result

    async def get_income_history(
        self,
        symbol: str,
        start_time_ms: int,
        limit: int = 100,
    ) -> list[dict]:
        if not (self.has_credentials and symbol):
            return []
        target_symbol = str(symbol).upper()
        now_ms = self._timestamp_ms()
        params = {
            "accountType": "UNIFIED",
            "category": "linear",
            "startTime": str(start_time_ms),
            "endTime": str(now_ms),
            "limit": str(min(max(int(limit), 1), 50)),
        }
        settle_currency = self._settle_currency_for_symbol(target_symbol)
        if settle_currency:
            params["currency"] = settle_currency

        data = await self._signed_request("GET", "/v5/account/transaction-log", params=params)
        if data.get("retCode") != 0:
            logger.warning(
                "Bybit transaction-log reconciliation failed for %s: retCode=%s retMsg=%s",
                target_symbol,
                data.get("retCode"),
                data.get("retMsg"),
            )
            data = {"result": {"list": []}}

        rows: list[dict] = []
        pnl_total = 0.0
        fee_total = 0.0
        funding_total = 0.0
        for row in data.get("result", {}).get("list", []) or []:
            if str(row.get("symbol", "")).upper() != target_symbol:
                continue
            try:
                cash_flow = float(row.get("cashFlow", 0) or 0)
            except Exception:
                cash_flow = 0.0
            try:
                fee = float(row.get("fee", 0) or 0)
            except Exception:
                fee = 0.0
            try:
                funding = float(row.get("funding", 0) or 0)
            except Exception:
                funding = 0.0

            if abs(cash_flow) > 0:
                pnl_total += cash_flow
            if abs(fee) > 0:
                fee_total += -fee
            if abs(funding) > 0:
                funding_total += funding

        if abs(pnl_total) > 0:
            rows.append({"incomeType": "REALIZED_PNL", "income": pnl_total})
        if abs(fee_total) > 0:
            rows.append({"incomeType": "COMMISSION", "income": fee_total})
        if abs(funding_total) > 0:
            rows.append({"incomeType": "FUNDING_FEE", "income": funding_total})

        if abs(pnl_total) <= 0 and abs(fee_total) <= 0:
            close_pnl_resp = await self._signed_request(
                "GET",
                "/v5/position/closed-pnl",
                params={
                    "category": "linear",
                    "symbol": target_symbol,
                    "startTime": str(start_time_ms),
                    "endTime": str(now_ms),
                    "limit": "50",
                },
            )
            if close_pnl_resp.get("retCode") == 0:
                close_pnl_total = 0.0
                close_fee_total = 0.0
                for row in close_pnl_resp.get("result", {}).get("list", []) or []:
                    if str(row.get("symbol", "")).upper() != target_symbol:
                        continue
                    try:
                        close_pnl_total += float(row.get("closedPnl", 0) or 0)
                    except Exception:
                        pass
                    try:
                        close_fee_total += -float(row.get("openFee", 0) or 0)
                    except Exception:
                        pass
                    try:
                        close_fee_total += -float(row.get("closeFee", 0) or 0)
                    except Exception:
                        pass
                if abs(close_pnl_total) > 0:
                    rows.append({"incomeType": "REALIZED_PNL", "income": close_pnl_total})
                if abs(close_fee_total) > 0:
                    rows.append({"incomeType": "COMMISSION", "income": close_fee_total})
            else:
                logger.warning(
                    "Bybit closed-pnl reconciliation failed for %s: retCode=%s retMsg=%s",
                    target_symbol,
                    close_pnl_resp.get("retCode"),
                    close_pnl_resp.get("retMsg"),
                )

        if not rows:
            logger.warning("Bybit reconciliation returned no income rows for %s", target_symbol)
        return rows

    async def emergency_flatten(
        self,
        symbol_quantities: Optional[dict[str, float]] = None,
    ) -> dict:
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
            sym = str(symbol).upper()
            target_symbols[sym] = target_symbols.get(sym, 0.0) + safe_qty

        async def _cancel_symbol(symbol: str):
            ok = await self.cancel_all_orders(symbol)
            if ok:
                cancelled_symbols.add(symbol)
            else:
                errors.append(f"cancel_all_orders failed: {symbol}")

        async def _close_symbol(symbol: str, qty: float):
            nonlocal closed_positions
            buy_result, sell_result = await asyncio.gather(
                self.market_close(symbol, "BUY", qty, suppress_reduceonly_reject_log=True),
                self.market_close(symbol, "SELL", qty, suppress_reduceonly_reject_log=True),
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
