import asyncio

import json

import aiohttp

from core.exchanges.bybit import BybitAdapter
from storage.models import OrderBookSnapshot


class _FakeResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status = status

    async def json(self):
        return self._payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeSession:
    def __init__(self, payload):
        self.payload = payload
        self.closed = False

    def get(self, url, timeout=None):
        return _FakeResponse(self.payload)

    def request(self, method, url, params=None, data=None, headers=None):
        return _FakeResponse(self.payload)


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

    async def receive_json(self):
        if not self.messages:
            return {}
        return json.loads(self.messages.pop(0).data)


class _HoldingWs(_FakeWs):
    def __init__(self, messages):
        super().__init__(messages)
        self._release = asyncio.Event()

    async def __anext__(self):
        if self.messages:
            return self.messages.pop(0)
        await self._release.wait()
        raise StopAsyncIteration

    def release(self):
        self._release.set()


class _FakeRealtimeSession(_FakeSession):
    def __init__(self, payload, ws):
        super().__init__(payload)
        self.ws = ws

    async def ws_connect(self, url):
        return self.ws


class _YieldingRealtimeSession(_FakeSession):
    def __init__(self, payload, websockets):
        super().__init__(payload)
        self.websockets = list(websockets)
        self.calls = 0

    async def ws_connect(self, url):
        self.calls += 1
        await asyncio.sleep(0)
        return self.websockets.pop(0)


def test_private_ws_execution_marks_sell_fill():
    async def scenario():
        adapter = BybitAdapter()
        received = []

        async def callback(data):
            received.append(data)

        await adapter.connect_user_data(callback)
        await adapter._handle_private_ws_message({
            "topic": "execution.fast.linear",
            "data": [
                {
                    "symbol": "BTCUSDT",
                    "orderId": "abc123",
                    "orderLinkId": "link123",
                    "execPrice": "100.1",
                    "execQty": "0.25",
                    "execTime": "1710000000001",
                    "side": "Sell",
                }
            ],
        })

        assert len(received) == 1
        message = received[0]
        assert message["e"] == "ORDER_TRADE_UPDATE"
        assert message["o"]["s"] == "BTCUSDT"
        assert message["o"]["i"] == "abc123"
        assert message["o"]["c"] == "link123"
        assert message["o"]["X"] == "FILLED"
        assert message["o"]["ap"] == "100.1"
        assert message["o"]["z"] == "0.25"

    asyncio.run(scenario())


def test_get_order_status_recovers_when_private_ws_is_late(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSession({
            "retCode": 0,
            "result": {
                "list": [
                    {
                        "orderId": "abc123",
                        "orderLinkId": "link123",
                        "orderStatus": "Filled",
                        "avgPrice": "100.1",
                        "cumExecQty": "0.25",
                        "updatedTime": "1710000000001",
                    }
                ]
            },
        })
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        recovered = await adapter.get_order_status("BTCUSDT", "abc123")

        assert recovered is not None
        assert recovered.status == "FILLED"
        assert recovered.order_id == "abc123"
        assert recovered.client_order_id == "link123"
        assert recovered.filled_price == 100.1
        assert recovered.filled_qty == 0.25

    asyncio.run(scenario())


def test_sync_time_uses_bybit_market_time_midpoint(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter._session = _FakeSession({
            "retCode": 0,
            "result": {
                "timeSecond": "1700000000",
                "timeNano": "1700000000600000000",
            },
        })
        times = iter([1700000000.000, 1700000000.200])
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: next(times))

        await adapter.sync_time()

        assert adapter.get_time_offset_ms() == 500
        assert adapter.get_clock_diagnostics()["sync_rtt_ms"] == 200
        assert adapter.get_clock_diagnostics()["server_time_ms"] == 1700000000600

    asyncio.run(scenario())


def test_trade_ws_connected_log_includes_explicit_exchange_time(monkeypatch):
    async def scenario():
        captured = []

        def fake_info(message: str, *args, **kwargs):
            rendered = message % args if args else message
            captured.append((rendered, kwargs.get("extra")))

        adapter = BybitAdapter()
        adapter._session = _FakeRealtimeSession({}, _FakeWs([]))
        adapter._time_offset_ms = 900
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.0)
        monkeypatch.setattr("core.exchanges.bybit.logger.info", fake_info)

        await adapter._ensure_trade_ws()

        assert captured
        assert captured[0][0] == "Bybit trade WS connected"
        assert captured[0][1] == {"exchange_time_ms": 1700000000900}

    asyncio.run(scenario())


def test_duplicate_filled_events_do_not_corrupt_result():
    async def scenario():
        adapter = BybitAdapter()
        received = []

        async def callback(data):
            received.append(data)

        await adapter.connect_user_data(callback)
        payload = {
            "topic": "order.linear",
            "data": [
                {
                    "symbol": "BTCUSDT",
                    "orderId": "abc123",
                    "orderLinkId": "link123",
                    "orderStatus": "Filled",
                    "avgPrice": "100.1",
                    "cumExecQty": "0.25",
                    "updatedTime": "1710000000001",
                }
            ],
        }

        await adapter._handle_private_ws_message(payload)
        await adapter._handle_private_ws_message(payload)

        assert len(received) == 1

    asyncio.run(scenario())


def test_connect_orderbook_subscribes_and_emits_snapshot():
    async def scenario():
        snapshots = []

        async def callback(snapshot: OrderBookSnapshot):
            snapshots.append(snapshot)

        ws = _FakeWs([
            _FakeWsMessage({
                "topic": "orderbook.1.BTCUSDT",
                "type": "snapshot",
                "data": {
                    "b": [["100.0", "2.5"]],
                    "a": [["100.1", "1.2"]],
                },
                "ts": 1710000000001,
            }),
        ])
        adapter = BybitAdapter()
        adapter._session = _FakeRealtimeSession({}, ws)

        await adapter.connect_orderbook("BTCUSDT", callback)
        await asyncio.sleep(0.05)

        assert ws.sent[0] == {
            "op": "subscribe",
            "args": ["orderbook.1.BTCUSDT"],
        }
        assert len(snapshots) == 1
        assert snapshots[0].best_bid == 100.0
        assert snapshots[0].best_ask == 100.1

    asyncio.run(scenario())


def test_connect_user_data_subscribes_private_topics_and_dispatches():
    async def scenario():
        received = []

        async def callback(data):
            received.append(data)

        ws = _FakeWs([
            _FakeWsMessage({"op": "auth", "success": True}),
            _FakeWsMessage({
                "topic": "execution.fast.linear",
                "data": [
                    {
                        "symbol": "BTCUSDT",
                        "orderId": "abc123",
                        "orderLinkId": "link123",
                        "execPrice": "100.1",
                        "execQty": "0.25",
                        "execTime": "1710000000001",
                    }
                ],
            }),
        ])
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeRealtimeSession({}, ws)

        await adapter.connect_user_data(callback)
        await asyncio.sleep(0.05)

        assert ws.sent[0]["op"] == "auth"
        assert ws.sent[1] == {
            "op": "subscribe",
            "args": ["order.linear", "execution.fast.linear"],
        }
        assert len(received) == 1
        assert received[0]["o"]["i"] == "abc123"

    asyncio.run(scenario())


def test_connect_user_data_reuses_single_private_ws_during_concurrent_start():
    async def scenario():
        received = []

        async def callback_one(data):
            received.append(("one", data))

        async def callback_two(data):
            received.append(("two", data))

        ws_one = _HoldingWs([
            _FakeWsMessage({"op": "auth", "success": True}),
        ])
        ws_two = _FakeWs([
            _FakeWsMessage({"op": "auth", "success": True}),
        ])
        session = _YieldingRealtimeSession({}, [ws_one, ws_two])

        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = session

        await asyncio.gather(
            adapter.connect_user_data(callback_one),
            adapter.connect_user_data(callback_two),
        )
        await asyncio.sleep(0.05)

        assert session.calls == 1
        assert adapter._ws_private is ws_one
        ws_one.release()

    asyncio.run(scenario())


def test_connect_market_trades_subscribes_and_dispatches_recent_trades():
    async def scenario():
        received = []

        async def callback(data):
            received.append(data)

        ws = _FakeWs([
            _FakeWsMessage({
                "topic": "publicTrade.BTCUSDT",
                "data": [
                    {
                        "T": 1710000000001,
                        "s": "BTCUSDT",
                        "S": "Sell",
                        "p": "100.05",
                        "v": "3",
                        "i": "trade-1",
                    }
                ],
            }),
        ])
        adapter = BybitAdapter()
        adapter._session = _FakeRealtimeSession({}, ws)

        await adapter.connect_market_trades("BTCUSDT", callback)
        await asyncio.sleep(0.05)

        assert ws.sent[0] == {
            "op": "subscribe",
            "args": ["publicTrade.BTCUSDT"],
        }
        assert received == [{
            "symbol": "BTCUSDT",
            "price": 100.05,
            "timestamp": 1710000000001,
            "side": "Sell",
        }]

    asyncio.run(scenario())
