import asyncio
import json
from types import SimpleNamespace

import aiohttp
import pytest

from core.exchanges.binance import BinanceAdapter
from storage.models import OrderBookSnapshot


class _FakeWsMessage:
    def __init__(self, data):
        self.type = aiohttp.WSMsgType.TEXT
        self.data = json.dumps(data)


class _FakeWs:
    def __init__(self, messages):
        self.messages = list(messages)
        self.sent = []
        self.closed = False

    async def send_json(self, payload: dict):
        self.sent.append(payload)

    async def close(self):
        self.closed = True

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.messages:
            raise StopAsyncIteration
        return self.messages.pop(0)


class _PendingWs(_FakeWs):
    async def __anext__(self):
        await asyncio.sleep(10)
        raise StopAsyncIteration


class _FakeSession:
    def __init__(self, ws):
        self.ws = ws
        self.closed = False
        self.connected_urls = []
        self.connected_kwargs = []

    async def ws_connect(self, url, **kwargs):
        self.connected_urls.append(url)
        self.connected_kwargs.append(kwargs)
        return self.ws


class _RetryWsSession(_FakeSession):
    def __init__(self, ws, failures_before_success: int = 1, exc_factory=None):
        super().__init__(ws)
        self.failures_before_success = failures_before_success
        self.exc_factory = exc_factory or (lambda: asyncio.TimeoutError())

    async def ws_connect(self, url, **kwargs):
        self.connected_urls.append(url)
        self.connected_kwargs.append(kwargs)
        if self.failures_before_success > 0:
            self.failures_before_success -= 1
            raise self.exc_factory()
        return self.ws


class _BlockingWsSession(_FakeSession):
    def __init__(self):
        super().__init__(_PendingWs([]))
        self.started = asyncio.Event()
        self.cancelled = asyncio.Event()

    async def ws_connect(self, url, **kwargs):
        self.connected_urls.append(url)
        self.connected_kwargs.append(kwargs)
        self.started.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            self.cancelled.set()
            raise
        return self.ws


class _SelfRemovingWs(_FakeWs):
    def __init__(self, adapter, store_name: str, symbol: str):
        super().__init__([])
        self.adapter = adapter
        self.store_name = store_name
        self.symbol = symbol

    async def close(self):
        store = getattr(self.adapter, self.store_name)
        store.pop(self.symbol, None)
        await super().close()


class _FakeHttpResponse:
    def __init__(self, status: int, payload):
        self.status = status
        self._payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def json(self):
        return self._payload

    async def text(self):
        return json.dumps(self._payload)


class _FakeHttpSession(_FakeSession):
    def __init__(self, ws, payload, status: int = 200):
        super().__init__(ws)
        self._payload = payload
        self._status = status
        self.http_requests = []

    def get(self, url, params=None, timeout=None, **kwargs):
        self.http_requests.append((url, params))
        return _FakeHttpResponse(self._status, self._payload)


class _RetryHttpSession(_FakeSession):
    def __init__(self, ws, payload, failures_before_success: int = 1):
        super().__init__(ws)
        self._payload = payload
        self.failures_before_success = failures_before_success
        self.http_requests = []

    def get(self, url, params=None, timeout=None, **kwargs):
        self.http_requests.append((url, params, timeout))
        if self.failures_before_success > 0:
            self.failures_before_success -= 1
            raise asyncio.TimeoutError()
        return _FakeHttpResponse(200, self._payload)


class _ProxyAwareHttpSession(_FakeHttpSession):
    def __init__(self, ws, payload, status: int = 200):
        super().__init__(ws, payload, status=status)
        self.http_request_kwargs = []

    def get(self, url, params=None, timeout=None, proxy=None):
        self.http_request_kwargs.append({"proxy": proxy, "timeout": timeout})
        return super().get(url, params=params, timeout=timeout)


def test_connect_orderbook_emits_snapshot():
    async def scenario():
        snapshots = []

        async def callback(snapshot: OrderBookSnapshot):
            snapshots.append(snapshot)

        ws = _FakeWs([
            _FakeWsMessage({
                "b": [["100.0", "2.5"]],
                "a": [["100.1", "1.2"]],
                "T": 1710000000001,
            }),
        ])
        adapter = BinanceAdapter()
        adapter._session = _FakeSession(ws)

        await adapter.connect_orderbook("BTCUSDT", callback)
        await asyncio.sleep(0.05)

        assert adapter._session.connected_urls[0] == (
            "wss://fstream.binance.com/public/ws/btcusdt@depth5@100ms"
        )
        assert len(snapshots) == 1
        assert snapshots[0].best_bid == 100.0
        assert snapshots[0].best_ask == 100.1

    asyncio.run(scenario())


def test_connect_market_trades_dispatches_agg_trade_with_side():
    async def scenario():
        received = []

        async def callback(data):
            received.append(data)

        ws = _FakeWs([
            _FakeWsMessage({
                "e": "aggTrade",
                "E": 1710000000002,
                "a": 12345,
                "s": "BTCUSDT",
                "p": "100.05",
                "q": "3",
                "T": 1710000000001,
                "m": True,
            }),
        ])
        adapter = BinanceAdapter()
        adapter._session = _FakeSession(ws)

        await adapter.connect_market_trades("BTCUSDT", callback)
        await asyncio.sleep(0.05)

        assert adapter._session.connected_urls[0] == (
            "wss://fstream.binance.com/market/ws/btcusdt@aggTrade"
        )
        assert received == [{
            "symbol": "BTCUSDT",
            "price": 100.05,
            "timestamp": 1710000000001,
            "side": "Sell",
        }]

    asyncio.run(scenario())


def test_connect_market_trades_deduplicates_repeated_events():
    async def scenario():
        received = []

        async def callback(data):
            received.append(data)

        payload = {
            "e": "aggTrade",
            "a": 12345,
            "s": "BTCUSDT",
            "p": "100.05",
            "T": 1710000000001,
            "m": False,
        }
        ws = _FakeWs([
            _FakeWsMessage(payload),
            _FakeWsMessage(payload),
        ])
        adapter = BinanceAdapter()
        adapter._session = _FakeSession(ws)

        await adapter.connect_market_trades("BTCUSDT", callback)
        await asyncio.sleep(0.05)

        assert len(received) == 1
        assert received[0]["side"] == "Buy"

    asyncio.run(scenario())


def test_connect_diff_depth_dispatches_full_depth_events():
    async def scenario():
        received = []

        async def callback(data):
            received.append(data)

        ws = _FakeWs([
            _FakeWsMessage({
                "e": "depthUpdate",
                "E": 1710000000002,
                "T": 1710000000001,
                "U": 100,
                "u": 101,
                "pu": 99,
                "b": [["100.0", "2.5"]],
                "a": [["100.1", "1.2"]],
            }),
        ])
        adapter = BinanceAdapter()
        adapter._session = _FakeSession(ws)

        await adapter.connect_diff_depth("BTCUSDT", callback)
        await asyncio.sleep(0.05)

        assert adapter._session.connected_urls[0] == (
            "wss://fstream.binance.com/public/ws/btcusdt@depth@100ms"
        )
        assert received == [{
            "e": "depthUpdate",
            "E": 1710000000002,
            "T": 1710000000001,
            "U": 100,
            "u": 101,
            "pu": 99,
            "b": [["100.0", "2.5"]],
            "a": [["100.1", "1.2"]],
        }]

    asyncio.run(scenario())


def test_get_depth_snapshot_reads_full_book_payload():
    async def scenario():
        adapter = BinanceAdapter()
        adapter._session = _FakeHttpSession(
            _FakeWs([]),
            {
                "lastUpdateId": 12345,
                "bids": [["100.0", "5.0"], ["99.9", "4.0"]],
                "asks": [["100.1", "6.0"], ["100.2", "7.0"]],
            },
        )

        snapshot = await adapter.get_depth_snapshot("BTCUSDT", limit=500)

        assert adapter._session.http_requests == [(
            "https://fapi.binance.com/fapi/v1/depth",
            {"symbol": "BTCUSDT", "limit": 500},
        )]
        assert snapshot["lastUpdateId"] == 12345
        assert snapshot["bids"][0] == ["100.0", "5.0"]
        assert snapshot["asks"][0] == ["100.1", "6.0"]

    asyncio.run(scenario())


def test_disconnect_market_trades_is_idempotent_when_ws_removed_during_close():
    async def scenario():
        adapter = BinanceAdapter()
        ws = _SelfRemovingWs(adapter, "_ws_public_trades", "BTCUSDT")
        adapter._public_trade_tasks["BTCUSDT"] = asyncio.create_task(asyncio.sleep(10))
        adapter._ws_public_trades["BTCUSDT"] = ws

        await adapter.disconnect_market_trades("BTCUSDT")

        assert ws.closed is True
        assert "BTCUSDT" not in adapter._ws_public_trades
        assert "BTCUSDT" not in adapter._public_trade_tasks

    asyncio.run(scenario())


def test_disconnect_diff_depth_is_idempotent_when_ws_removed_during_close():
    async def scenario():
        adapter = BinanceAdapter()
        ws = _SelfRemovingWs(adapter, "_ws_diff_depths", "BTCUSDT")
        adapter._diff_depth_tasks["BTCUSDT"] = asyncio.create_task(asyncio.sleep(10))
        adapter._ws_diff_depths["BTCUSDT"] = ws

        await adapter.disconnect_diff_depth("BTCUSDT")

        assert ws.closed is True
        assert "BTCUSDT" not in adapter._ws_diff_depths
        assert "BTCUSDT" not in adapter._diff_depth_tasks

    asyncio.run(scenario())


def test_prepare_trading_channel_retries_ws_api_connect_after_timeout():
    async def scenario():
        adapter = BinanceAdapter()
        adapter._session = _RetryWsSession(_FakeWs([]), failures_before_success=1)

        async def fake_sync():
            return

        adapter._sync_server_time = fake_sync

        await adapter.prepare_trading_channel("BTCUSDT")

        assert len(adapter._session.connected_urls) == 2
        assert adapter.is_trading_channel_ready() is True

    asyncio.run(scenario())


def test_connect_market_trades_retries_ws_connect_after_timeout():
    async def scenario():
        received = []

        async def callback(data):
            received.append(data)

        ws = _FakeWs([
            _FakeWsMessage({
                "e": "aggTrade",
                "a": 12345,
                "s": "BTCUSDT",
                "p": "100.05",
                "T": 1710000000001,
                "m": False,
            }),
        ])
        adapter = BinanceAdapter()
        adapter._session = _RetryWsSession(ws, failures_before_success=1)

        await adapter.connect_market_trades("BTCUSDT", callback)
        await asyncio.sleep(0.2)

        assert len(adapter._session.connected_urls) == 2
        assert received[0]["price"] == 100.05

    asyncio.run(scenario())


def test_connect_market_trades_waits_for_initial_ws_connection_before_return():
    async def scenario():
        ws = _PendingWs([])
        adapter = BinanceAdapter()
        adapter._session = _RetryWsSession(ws, failures_before_success=0)

        await adapter.connect_market_trades("BTCUSDT", lambda data: data)

        assert adapter.is_market_trades_connected("BTCUSDT") is True

    asyncio.run(scenario())


def test_cancel_connect_market_trades_stops_pending_listener():
    async def scenario():
        adapter = BinanceAdapter()
        session = _BlockingWsSession()
        adapter._session = session

        task = asyncio.create_task(adapter.connect_market_trades("BTCUSDT", lambda data: data))
        await session.started.wait()

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert session.cancelled.is_set()
        assert "BTCUSDT" not in adapter._public_trade_tasks
        assert adapter.is_market_trades_connected("BTCUSDT") is False

    asyncio.run(scenario())


def test_connect_diff_depth_waits_for_initial_ws_connection_before_return():
    async def scenario():
        ws = _PendingWs([])
        adapter = BinanceAdapter()
        adapter._session = _RetryWsSession(ws, failures_before_success=0)

        await adapter.connect_diff_depth("BTCUSDT", lambda data: data)

        assert adapter.is_diff_depth_connected("BTCUSDT") is True

    asyncio.run(scenario())


def test_connect_user_data_uses_private_ws_endpoint(monkeypatch):
    async def scenario():
        ws = _PendingWs([])
        adapter = BinanceAdapter()
        adapter._session = _FakeSession(ws)

        async def fake_get_listen_key():
            return "listen-key-1"

        monkeypatch.setattr(adapter, "_get_listen_key", fake_get_listen_key)

        async def callback(_data):
            return None

        await adapter.connect_user_data(callback)
        await asyncio.sleep(0)

        assert adapter._session.connected_urls == [
            "wss://fstream.binance.com/private/ws?listenKey=listen-key-1&events=ORDER_TRADE_UPDATE/ACCOUNT_UPDATE"
        ]

        await adapter.disconnect_user_data(callback)

    asyncio.run(scenario())


def test_cancel_connect_diff_depth_stops_pending_listener():
    async def scenario():
        adapter = BinanceAdapter()
        session = _BlockingWsSession()
        adapter._session = session

        task = asyncio.create_task(adapter.connect_diff_depth("BTCUSDT", lambda data: data))
        await session.started.wait()

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert session.cancelled.is_set()
        assert "BTCUSDT" not in adapter._diff_depth_tasks
        assert adapter.is_diff_depth_connected("BTCUSDT") is False

    asyncio.run(scenario())


def test_get_depth_snapshot_retries_after_timeout():
    async def scenario():
        adapter = BinanceAdapter()
        adapter._session = _RetryHttpSession(
            _FakeWs([]),
            {
                "lastUpdateId": 12345,
                "bids": [["100.0", "5.0"]],
                "asks": [["100.1", "6.0"]],
            },
            failures_before_success=1,
        )

        snapshot = await adapter.get_depth_snapshot("BTCUSDT", limit=500)

        assert len(adapter._session.http_requests) == 2
        assert snapshot["lastUpdateId"] == 12345

    asyncio.run(scenario())


def test_detect_proxy_url_uses_winhttp_proxy(monkeypatch):
    monkeypatch.delenv("BINANCE_PROXY", raising=False)
    monkeypatch.delenv("HTTPS_PROXY", raising=False)
    monkeypatch.delenv("HTTP_PROXY", raising=False)
    monkeypatch.delenv("ALL_PROXY", raising=False)
    monkeypatch.setattr(
        "core.exchanges.binance.subprocess.run",
        lambda *args, **kwargs: SimpleNamespace(
            stdout="""
Current WinHTTP proxy settings:

    Proxy Server(s) :  127.0.0.1:10801
    Bypass List     :  (none)
"""
        ),
    )

    adapter = BinanceAdapter()

    assert adapter._detect_proxy_url() == "http://127.0.0.1:10801"


def test_detect_proxy_url_prefers_binance_proxy(monkeypatch):
    monkeypatch.setenv("BINANCE_PROXY", "127.0.0.1:10802")

    adapter = BinanceAdapter()

    assert adapter._detect_proxy_url() == "http://127.0.0.1:10802"


def test_connect_market_trades_passes_detected_proxy_to_ws_connect():
    async def scenario():
        received = []

        async def callback(data):
            received.append(data)

        ws = _PendingWs([])
        adapter = BinanceAdapter()
        adapter._session = _FakeSession(ws)
        adapter._proxy_url = "http://127.0.0.1:10801"

        await adapter.connect_market_trades("BTCUSDT", callback)

        assert adapter._session.connected_kwargs[0]["proxy"] == "http://127.0.0.1:10801"

    asyncio.run(scenario())


def test_connect_market_trades_refreshes_proxy_when_missing(monkeypatch):
    async def scenario():
        ws = _PendingWs([])
        adapter = BinanceAdapter()
        adapter._session = _FakeSession(ws)
        adapter._proxy_url = None
        monkeypatch.setattr(adapter, "_detect_proxy_url", lambda: "http://127.0.0.1:10801")

        await adapter.connect_market_trades("BTCUSDT", lambda data: data)

        assert adapter._proxy_url == "http://127.0.0.1:10801"
        assert adapter._session.connected_kwargs[0]["proxy"] == "http://127.0.0.1:10801"

    asyncio.run(scenario())


def test_effective_timeout_expands_when_proxy_is_configured():
    adapter = BinanceAdapter()
    adapter._proxy_url = "http://127.0.0.1:10801"

    assert adapter._effective_timeout(5) == 12.0
    assert adapter._effective_timeout(8) == 12.0
    assert adapter._effective_timeout(15) == 15.0


def test_get_depth_snapshot_passes_detected_proxy_to_http_get():
    async def scenario():
        adapter = BinanceAdapter()
        adapter._session = _ProxyAwareHttpSession(
            _FakeWs([]),
            {
                "lastUpdateId": 12345,
                "bids": [["100.0", "5.0"]],
                "asks": [["100.1", "6.0"]],
            },
        )
        adapter._proxy_url = "http://127.0.0.1:10801"

        snapshot = await adapter.get_depth_snapshot("BTCUSDT", limit=100)

        assert snapshot["lastUpdateId"] == 12345
        assert adapter._session.http_request_kwargs[0]["proxy"] == "http://127.0.0.1:10801"
        assert adapter._session.http_request_kwargs[0]["timeout"] == 12.0

    asyncio.run(scenario())


def test_get_depth_snapshot_sets_rest_backoff_on_rate_limit():
    async def scenario():
        adapter = BinanceAdapter()
        adapter._session = _FakeHttpSession(
            _FakeWs([]),
            {"code": -1003, "msg": "Way too many requests; IP banned until 1775990699898."},
            status=418,
        )

        snapshot = await adapter.get_depth_snapshot("BTCUSDT", limit=100)

        assert snapshot == {}
        assert adapter._rest_blocked_until_ms == 1775990699898

    asyncio.run(scenario())


def test_get_funding_rates_respects_rest_backoff_without_hitting_http():
    async def scenario():
        adapter = BinanceAdapter()
        session = _FakeHttpSession(_FakeWs([]), [])
        adapter._session = session
        adapter._rest_blocked_until_ms = 9999999999999

        rates = await adapter.get_funding_rates()

        assert rates == []
        assert session.http_requests == []

    asyncio.run(scenario())
