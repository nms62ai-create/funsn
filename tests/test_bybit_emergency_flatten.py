import asyncio
import json

from core.exchanges.bybit import BybitAdapter
from storage.models import OrderResult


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
    def __init__(self, payloads):
        self.payloads = payloads
        self.calls = []
        self.closed = False

    def request(self, method, url, params=None, data=None, headers=None):
        self.calls.append({
            "method": method,
            "url": url,
            "params": params,
            "data": data,
            "headers": headers,
        })
        payload = self.payloads[len(self.calls) - 1]
        return _FakeResponse(payload)


def test_cancel_all_orders_uses_signed_rest_request(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSession([
            {"retCode": 0, "retMsg": "OK", "result": {"success": "1"}},
        ])
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        result = await adapter.cancel_all_orders("BTCUSDT")

        assert result is True
        call = adapter._session.calls[-1]
        assert call["url"].endswith("/v5/order/cancel-all")
        assert json.loads(call["data"]) == {
            "category": "linear",
            "symbol": "BTCUSDT",
        }

    asyncio.run(scenario())


def test_get_symbol_exposure_returns_open_orders_and_position_qty(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSession([
            {
                "retCode": 0,
                "result": {
                    "list": [
                        {"orderId": "1"},
                        {"orderId": "2"},
                    ]
                },
            },
            {
                "retCode": 0,
                "result": {
                    "list": [
                        {"symbol": "BTCUSDT", "size": "0.5", "side": "Sell"},
                    ]
                },
            },
        ])
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        exposure = await adapter.get_symbol_exposure("BTCUSDT")

        assert exposure == {"open_orders": 2, "position_qty": -0.5}

    asyncio.run(scenario())


def test_emergency_flatten_cancels_and_closes_symbols():
    async def scenario():
        adapter = BybitAdapter()
        calls = []

        async def fake_cancel(symbol: str):
            calls.append(("cancel", symbol))
            return True

        async def fake_market_close(symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
            calls.append(("close", symbol, side, quantity, suppress_reduceonly_reject_log))
            return OrderResult(order_id=f"{side}-1", status="FILLED")

        adapter.cancel_all_orders = fake_cancel
        adapter.market_close = fake_market_close

        result = await adapter.emergency_flatten(symbol_quantities={"BTCUSDT": 0.5})

        assert result["cancelled_symbols"] == 1
        assert result["closed_positions"] == 1
        assert result["errors"] == []
        assert ("cancel", "BTCUSDT") in calls
        assert ("close", "BTCUSDT", "BUY", 0.5, True) in calls
        assert ("close", "BTCUSDT", "SELL", 0.5, True) in calls

    asyncio.run(scenario())
