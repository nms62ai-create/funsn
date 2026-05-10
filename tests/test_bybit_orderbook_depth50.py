import asyncio
import json

import aiohttp

from core.exchanges.bybit import BybitAdapter


class _FakeWsMessage:
    def __init__(self, payload: dict):
        self.type = aiohttp.WSMsgType.TEXT
        self.data = json.dumps(payload)


class _FakePublicWs:
    def __init__(self, messages):
        self.messages = [_FakeWsMessage(message) for message in messages]
        self.sent = []
        self.closed = False

    async def send_json(self, payload: dict):
        self.sent.append(payload)

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self.messages:
            return self.messages.pop(0)
        await asyncio.sleep(3600)
        raise StopAsyncIteration

    async def close(self):
        self.closed = True


class _FakePublicSession:
    def __init__(self, ws):
        self.ws = ws
        self.closed = False
        self.ws_urls = []

    async def ws_connect(self, url):
        self.ws_urls.append(url)
        return self.ws


def test_connect_orderbook_depth50_subscribes_and_applies_delta():
    async def scenario():
        ws = _FakePublicWs([
            {
                "topic": "orderbook.50.BTCUSDT",
                "type": "snapshot",
                "ts": 1000,
                "data": {
                    "s": "BTCUSDT",
                    "b": [["99", "2"], ["98", "3"]],
                    "a": [["101", "1.5"], ["102", "2.5"]],
                },
            },
            {
                "topic": "orderbook.50.BTCUSDT",
                "type": "delta",
                "ts": 1010,
                "data": {
                    "s": "BTCUSDT",
                    "b": [["99", "0"], ["97", "5"]],
                    "a": [["101", "4"]],
                },
            },
        ])
        adapter = BybitAdapter()
        adapter._session = _FakePublicSession(ws)
        snapshots = []
        got_delta = asyncio.Event()

        async def on_depth(snapshot):
            snapshots.append(snapshot)
            if len(snapshots) == 2:
                got_delta.set()

        await adapter.connect_orderbook_depth("BTCUSDT", on_depth, depth=50)
        await asyncio.wait_for(got_delta.wait(), timeout=1.0)
        await adapter.disconnect_orderbook_depth("BTCUSDT")

        assert ws.sent[0] == {"op": "subscribe", "args": ["orderbook.50.BTCUSDT"]}
        assert snapshots[0].bids == [(99.0, 2.0), (98.0, 3.0)]
        assert snapshots[0].asks == [(101.0, 1.5), (102.0, 2.5)]
        assert snapshots[1].bids == [(98.0, 3.0), (97.0, 5.0)]
        assert snapshots[1].asks == [(101.0, 4.0), (102.0, 2.5)]
        assert snapshots[1].best_bid == 98.0
        assert snapshots[1].best_ask == 101.0

    asyncio.run(scenario())


def test_public_trades_include_quantity():
    async def scenario():
        ws = _FakePublicWs([
            {
                "topic": "publicTrade.BTCUSDT",
                "data": [
                    {
                        "i": "trade-1",
                        "T": 1000,
                        "p": "100.5",
                        "v": "2.75",
                        "S": "Sell",
                    }
                ],
            }
        ])
        adapter = BybitAdapter()
        adapter._session = _FakePublicSession(ws)
        trades = []
        got_trade = asyncio.Event()

        async def on_trade(trade):
            trades.append(trade)
            got_trade.set()

        await adapter.connect_market_trades("BTCUSDT", on_trade)
        await asyncio.wait_for(got_trade.wait(), timeout=1.0)
        await adapter.disconnect_market_trades("BTCUSDT")

        assert trades == [{
            "symbol": "BTCUSDT",
            "price": 100.5,
            "quantity": 2.75,
            "timestamp": 1000,
            "side": "Sell",
        }]

    asyncio.run(scenario())


def test_place_ioc_limit_order_uses_ioc_time_in_force():
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        captured = {}

        async def fake_trade_request(op: str, args: list[dict], symbol=None):
            captured["op"] = op
            captured["args"] = args
            return {
                "retCode": 0,
                "retMsg": "OK",
                "data": {
                    "orderId": "ioc123",
                    "orderLinkId": "link-ioc",
                },
            }

        adapter._trade_ws_request = fake_trade_request

        order = await adapter.place_ioc_limit_order("BTCUSDT", "BUY", 100.5, 0.25)

        assert captured["op"] == "order.create"
        assert captured["args"][0]["side"] == "Buy"
        assert captured["args"][0]["orderType"] == "Limit"
        assert captured["args"][0]["timeInForce"] == "IOC"
        assert captured["args"][0]["price"] == "100.5"
        assert captured["args"][0]["qty"] == "0.25"
        assert order.status == "NEW"
        assert order.order_id == "ioc123"

    asyncio.run(scenario())
