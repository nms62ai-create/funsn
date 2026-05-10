import asyncio
import hashlib
import hmac
import json
import pytest

from core.exchanges.bybit import BybitAdapter


def _expected_signature(secret: str, payload: str) -> str:
    return hmac.new(
        secret.encode("utf-8"),
        payload.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


class _FakeResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status = status

    async def json(self):
        return self._payload

    async def text(self):
        return json.dumps(self._payload)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeSession:
    def __init__(self, payload=None):
        self.payload = payload or {"retCode": 0, "retMsg": "OK", "result": {}}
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
        return _FakeResponse(self.payload)


class _FakeSequenceSession:
    def __init__(self, payloads):
        self.payloads = list(payloads)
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
        if not self.payloads:
            raise AssertionError("No more fake payloads queued")
        return _FakeResponse(self.payloads.pop(0))


class _FakeTradeWs:
    def __init__(self, responses):
        self.responses = list(responses)
        self.sent = []
        self.closed = False

    async def send_json(self, payload: dict):
        self.sent.append(payload)

    async def receive_json(self):
        if not self.responses:
            raise AssertionError("No more WebSocket responses queued")
        return self.responses.pop(0)

    async def close(self):
        self.closed = True


class _FakeInfiniteTradeWs(_FakeTradeWs):
    async def receive_json(self):
        if self.responses:
            return self.responses.pop(0)
        await asyncio.sleep(3600)
        raise AssertionError("unreachable")


class _FlakyTradeWs(_FakeTradeWs):
    def __init__(self, responses, *, fail_on_send_calls=None, error=None):
        super().__init__(responses)
        self.fail_on_send_calls = set(fail_on_send_calls or set())
        self.error = error or RuntimeError("Cannot write to closing transport")
        self.send_calls = 0

    async def send_json(self, payload: dict):
        self.send_calls += 1
        self.sent.append(payload)
        if self.send_calls in self.fail_on_send_calls:
            self.closed = True
            raise self.error


class _FakeTradeSession(_FakeSession):
    def __init__(self, ws, payload=None):
        super().__init__(payload=payload)
        self.ws = ws
        self.ws_urls = []

    async def ws_connect(self, url):
        self.ws_urls.append(url)
        return self.ws


class _FakeTradeSequenceSession(_FakeSession):
    def __init__(self, websockets, payload=None):
        super().__init__(payload=payload)
        self.websockets = list(websockets)
        self.ws_urls = []

    async def ws_connect(self, url):
        self.ws_urls.append(url)
        if not self.websockets:
            raise AssertionError("No more fake trade websockets queued")
        return self.websockets.pop(0)


class _FakeUuid:
    def __init__(self, value: str):
        self.value = value
        self.hex = value

    def __str__(self):
        return self.value


def test_rest_signature_matches_bybit_guide(monkeypatch):
    adapter = BybitAdapter()
    adapter.set_credentials("test_api_key", "test_api_secret")
    monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

    headers = adapter._auth_headers("GET", params={
        "category": "linear",
        "symbol": "BTCUSDT",
    })

    expected = _expected_signature(
        "test_api_secret",
        "1700000000123test_api_key15000category=linear&symbol=BTCUSDT",
    )
    assert headers["X-BAPI-API-KEY"] == "test_api_key"
    assert headers["X-BAPI-SIGN"] == expected
    assert headers["X-BAPI-TIMESTAMP"] == "1700000000123"
    assert headers["X-BAPI-RECV-WINDOW"] == "15000"


def test_signed_get_uses_same_param_order_for_signature_and_request(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSession()
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        await adapter._signed_request(
            "GET",
            "/v5/account/transaction-log",
            params={
                "accountType": "UNIFIED",
                "category": "linear",
                "startTime": "1710000000000",
                "endTime": "1710000009999",
                "limit": "50",
                "currency": "USDT",
            },
        )

        call = adapter._session.calls[-1]
        expected_payload = (
            "1700000000123test_api_key15000"
            "accountType=UNIFIED&category=linear&startTime=1710000000000&"
            "endTime=1710000009999&limit=50&currency=USDT"
        )
        assert call["params"] == [
            ("accountType", "UNIFIED"),
            ("category", "linear"),
            ("startTime", "1710000000000"),
            ("endTime", "1710000009999"),
            ("limit", "50"),
            ("currency", "USDT"),
        ]
        assert call["headers"]["X-BAPI-SIGN"] == _expected_signature(
            "test_api_secret",
            expected_payload,
        )

    asyncio.run(scenario())


def test_set_position_mode_enforces_one_way_before_trading(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSession()
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        result = await adapter.set_margin_type("BTCUSDT", "CROSSED")

        assert result is True
        call = adapter._session.calls[-1]
        assert call["method"] == "POST"
        assert call["url"].endswith("/v5/position/switch-mode")
        assert json.loads(call["data"]) == {
            "category": "linear",
            "symbol": "BTCUSDT",
            "mode": 0,
        }

    asyncio.run(scenario())


def test_set_leverage_uses_signed_rest_request(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSession()
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        result = await adapter.set_leverage("BTCUSDT", 6)

        assert result is True
        call = adapter._session.calls[-1]
        assert call["url"].endswith("/v5/position/set-leverage")
        assert json.loads(call["data"]) == {
            "category": "linear",
            "symbol": "BTCUSDT",
            "buyLeverage": "6",
            "sellLeverage": "6",
        }

    asyncio.run(scenario())


def test_set_leverage_treats_not_modified_as_success(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSession(payload={"retCode": 110043, "retMsg": "Set leverage has not been modified.", "result": {}})
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        result = await adapter.set_leverage("BTCUSDT", 5)

        assert result is True

    asyncio.run(scenario())


def test_place_limit_order_uses_bybit_trade_ws_payload():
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
                    "orderId": "abc123",
                    "orderLinkId": "link123",
                },
            }

        adapter._trade_ws_request = fake_trade_request

        order = await adapter.place_limit_order("BTCUSDT", "SELL", 64000.5, 0.25)

        assert captured["op"] == "order.create"
        assert captured["args"][0]["category"] == "linear"
        assert captured["args"][0]["symbol"] == "BTCUSDT"
        assert captured["args"][0]["side"] == "Sell"
        assert captured["args"][0]["orderType"] == "Limit"
        assert captured["args"][0]["timeInForce"] == "GTC"
        assert captured["args"][0]["price"] == "64000.5"
        assert captured["args"][0]["qty"] == "0.25"
        assert order.status == "NEW"
        assert order.order_id == "abc123"

    asyncio.run(scenario())


def test_place_limit_order_can_be_reduce_only():
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        captured = {}

        async def fake_trade_request(op, args, symbol=None):
            captured["op"] = op
            captured["args"] = args
            captured["symbol"] = symbol
            return {
                "retCode": 0,
                "data": {
                    "orderId": "tp-1",
                    "orderLinkId": args[0]["orderLinkId"],
                },
            }

        adapter._trade_ws_request = fake_trade_request

        order = await adapter.place_limit_order(
            "BTCUSDT",
            "SELL",
            64100.0,
            0.25,
            reduce_only=True,
        )

        assert order.order_id == "tp-1"
        assert captured["args"][0]["reduceOnly"] is True
        assert captured["args"][0]["timeInForce"] == "GTC"

    asyncio.run(scenario())


def test_trade_ws_request_skips_auth_ack_and_matches_req_id(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        trade_ws = _FakeTradeWs([
            {"retCode": 0, "retMsg": "OK", "op": "auth"},
            {"reqId": "someone-else", "retCode": 0, "retMsg": "OK", "op": "order.create", "data": {"orderId": "other"}},
            {"reqId": "fixed-req-id", "retCode": 0, "retMsg": "OK", "op": "order.create", "data": {"orderId": "abc123", "orderLinkId": "link123"}},
        ])
        adapter._session = _FakeTradeSession(trade_ws)
        monkeypatch.setattr("core.exchanges.bybit.uuid.uuid4", lambda: "fixed-req-id")

        response = await adapter._trade_ws_request("order.create", [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "side": "Sell",
            "orderType": "Limit",
            "timeInForce": "GTC",
            "price": "100",
            "qty": "1",
        }])

        assert response["reqId"] == "fixed-req-id"
        assert response["data"]["orderId"] == "abc123"
        assert trade_ws.sent[0]["op"] == "auth"
        assert trade_ws.sent[1]["reqId"] == "fixed-req-id"

    asyncio.run(scenario())


def test_trade_ws_request_resyncs_and_retries_on_timestamp_error(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        trade_ws = _FakeTradeWs([
            {"retCode": 0, "retMsg": "OK", "op": "auth"},
            {
                "reqId": "first-req",
                "retCode": 10002,
                "retMsg": "invalid request, please check your server timestamp or recv_window param",
                "op": "order.create",
            },
            {
                "reqId": "second-req",
                "retCode": 0,
                "retMsg": "OK",
                "op": "order.create",
                "data": {"orderId": "abc123", "orderLinkId": "link123"},
            },
        ])
        adapter._session = _FakeTradeSession(trade_ws)
        req_ids = iter(["first-req", "second-req"])
        monkeypatch.setattr("core.exchanges.bybit.uuid.uuid4", lambda: next(req_ids))

        sync_calls = 0

        async def fake_sync():
            nonlocal sync_calls
            sync_calls += 1

        adapter._sync_server_time = fake_sync

        response = await adapter._trade_ws_request("order.create", [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "side": "Sell",
            "orderType": "Limit",
            "timeInForce": "GTC",
            "price": "100",
            "qty": "1",
        }])

        assert response["reqId"] == "second-req"
        assert response["data"]["orderId"] == "abc123"
        assert sync_calls == 1
        request_messages = [payload for payload in trade_ws.sent if payload.get("op") == "order.create"]
        assert len(request_messages) == 2

    asyncio.run(scenario())


def test_prepare_trading_channel_authenticates_once_and_reuses_trade_ws(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        trade_ws = _FakeTradeWs([
            {"retCode": 0, "retMsg": "OK", "op": "auth"},
            {"reqId": "first-req", "retCode": 0, "retMsg": "OK", "op": "order.create", "data": {"orderId": "1", "orderLinkId": "L1"}},
            {"reqId": "second-req", "retCode": 0, "retMsg": "OK", "op": "order.create", "data": {"orderId": "2", "orderLinkId": "L2"}},
        ])
        adapter._session = _FakeTradeSession(trade_ws)
        req_ids = iter(["first-req", "second-req"])
        monkeypatch.setattr("core.exchanges.bybit.uuid.uuid4", lambda: next(req_ids))

        await adapter.prepare_trading_channel("BTCUSDT")

        await adapter._trade_ws_request("order.create", [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "side": "Sell",
            "orderType": "Limit",
            "timeInForce": "GTC",
            "price": "100",
            "qty": "1",
        }])
        await adapter._trade_ws_request("order.create", [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "side": "Buy",
            "orderType": "Limit",
            "timeInForce": "GTC",
            "price": "99",
            "qty": "1",
        }])

        auth_messages = [payload for payload in trade_ws.sent if payload.get("op") == "auth"]
        request_messages = [payload for payload in trade_ws.sent if payload.get("op") == "order.create"]

        assert len(auth_messages) == 1
        assert len(request_messages) == 2

    asyncio.run(scenario())


def test_trade_ws_request_reconnects_when_transport_is_closing(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        first_ws = _FlakyTradeWs(
            [{"retCode": 0, "retMsg": "OK", "op": "auth"}],
            fail_on_send_calls={2},
        )
        second_ws = _FakeTradeWs([
            {"retCode": 0, "retMsg": "OK", "op": "auth"},
            {
                "reqId": "second-req",
                "retCode": 0,
                "retMsg": "OK",
                "op": "order.create",
                "data": {"orderId": "abc123", "orderLinkId": "link123"},
            },
        ])
        adapter._session = _FakeTradeSequenceSession([first_ws, second_ws])
        req_ids = iter(["first-req", "second-req"])
        monkeypatch.setattr("core.exchanges.bybit.uuid.uuid4", lambda: next(req_ids))

        response = await adapter._trade_ws_request("order.create", [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "side": "Sell",
            "orderType": "Limit",
            "timeInForce": "GTC",
            "price": "100",
            "qty": "1",
        }])

        assert response["reqId"] == "second-req"
        assert response["data"]["orderId"] == "abc123"
        assert first_ws.closed is True
        assert second_ws.sent[0]["op"] == "auth"
        assert second_ws.sent[1]["op"] == "order.create"

    asyncio.run(scenario())


def test_prepare_trading_channel_reconnects_when_auth_transport_is_closing(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        first_ws = _FlakyTradeWs([], fail_on_send_calls={1})
        second_ws = _FakeTradeWs([
            {"retCode": 0, "retMsg": "OK", "op": "auth"},
        ])
        adapter._session = _FakeTradeSequenceSession([first_ws, second_ws])

        await adapter.prepare_trading_channel("BTCUSDT")

        assert first_ws.closed is True
        assert second_ws.sent[0]["op"] == "auth"
        assert adapter._ws_trade is second_ws
        assert adapter._trade_ws_authenticated is True

    asyncio.run(scenario())


def test_prepare_trading_channel_enables_trade_keepalive_and_max_active_time():
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        trade_ws = _FakeInfiniteTradeWs([
            {"retCode": 0, "retMsg": "OK", "op": "auth"},
        ])
        session = _FakeTradeSession(trade_ws)
        adapter._session = session

        await adapter.prepare_trading_channel("BTCUSDT")
        await asyncio.sleep(0)

        assert session.ws_urls == [f"{adapter.WS_TRADE_BASE}?max_active_time=1m"]
        assert adapter._trade_ws_authenticated is True
        assert adapter._trade_ws_keepalive_task is not None

        await adapter._reset_trade_ws()
        assert trade_ws.sent[0]["op"] == "auth"
        assert any(payload.get("op") == "ping" for payload in trade_ws.sent[1:])
        assert adapter._trade_ws_keepalive_task is None

    asyncio.run(scenario())


def test_prepare_trading_channel_uses_isolated_trade_ws_per_symbol(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        btc_ws = _FakeTradeWs([
            {"retCode": 0, "retMsg": "OK", "op": "auth"},
            {"reqId": "btc-req", "retCode": 0, "retMsg": "OK", "op": "order.create", "data": {"orderId": "btc-1", "orderLinkId": "btc-link"}},
        ])
        eth_ws = _FakeTradeWs([
            {"retCode": 0, "retMsg": "OK", "op": "auth"},
            {"reqId": "eth-req", "retCode": 0, "retMsg": "OK", "op": "order.create", "data": {"orderId": "eth-1", "orderLinkId": "eth-link"}},
        ])
        session = _FakeTradeSequenceSession([btc_ws, eth_ws])
        adapter._session = session
        req_ids = iter(["btc-req", "eth-req"])
        monkeypatch.setattr("core.exchanges.bybit.uuid.uuid4", lambda: _FakeUuid(next(req_ids)))

        await adapter.prepare_trading_channel("BTCUSDT")
        await adapter.prepare_trading_channel("ETHUSDT")

        await adapter._trade_ws_request("order.create", [{
            "category": "linear",
            "symbol": "BTCUSDT",
            "side": "Sell",
            "orderType": "Limit",
            "timeInForce": "GTC",
            "price": "100",
            "qty": "1",
        }])
        await adapter._trade_ws_request("order.create", [{
            "category": "linear",
            "symbol": "ETHUSDT",
            "side": "Sell",
            "orderType": "Limit",
            "timeInForce": "GTC",
            "price": "200",
            "qty": "2",
        }])

        assert session.ws_urls == [
            f"{adapter.WS_TRADE_BASE}?max_active_time=1m",
            f"{adapter.WS_TRADE_BASE}?max_active_time=1m",
        ]
        assert any(payload.get("op") == "auth" for payload in btc_ws.sent)
        assert any(payload.get("op") == "auth" for payload in eth_ws.sent)
        assert btc_ws.sent[-1]["args"][0]["symbol"] == "BTCUSDT"
        assert eth_ws.sent[-1]["args"][0]["symbol"] == "ETHUSDT"

    asyncio.run(scenario())


def test_market_close_maps_no_position_to_safe_result():
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")

        async def fake_trade_request(op: str, args: list[dict], symbol=None):
            return {
                "retCode": 110017,
                "retMsg": "Reduce-only rule not satisfied",
            }

        adapter._trade_ws_request = fake_trade_request

        result = await adapter.market_close("BTCUSDT", "BUY", 0.25)

        assert result.status == "NO_POSITION"

    asyncio.run(scenario())


def test_place_market_order_uses_trade_ws_request(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)
        monkeypatch.setattr("core.exchanges.bybit.uuid.uuid4", lambda: _FakeUuid("abcdef1234567890abcdef1234567890"))

        async def fake_trade_request(op: str, args: list[dict], symbol=None):
            assert op == "order.create"
            assert symbol == "BTCUSDT"
            assert args == [{
                "category": "linear",
                "symbol": "BTCUSDT",
                "side": "Buy",
                "orderType": "Market",
                "qty": "0.25",
                "orderLinkId": "FSNPOabcdef1234567890ab",
            }]
            return {
                "retCode": 0,
                "retMsg": "OK",
                "data": {"orderId": "ws-order-1", "orderLinkId": "ws-link-1"},
            }

        adapter._trade_ws_request = fake_trade_request

        order = await adapter.place_market_order("BTCUSDT", "BUY", 0.25)

        assert order.order_id == "ws-order-1"
        assert order.status == "NEW"
        assert getattr(order, "_source", "") == "WS"

    asyncio.run(scenario())


def test_place_market_order_maps_reduce_only_no_position_to_safe_result(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)
        monkeypatch.setattr("core.exchanges.bybit.uuid.uuid4", lambda: _FakeUuid("abcdef1234567890abcdef1234567890"))

        async def fake_trade_request(op: str, args: list[dict], symbol=None):
            assert op == "order.create"
            assert symbol == "BTCUSDT"
            assert args == [{
                "category": "linear",
                "symbol": "BTCUSDT",
                "side": "Sell",
                "orderType": "Market",
                "qty": "0.25",
                "orderLinkId": "FSNPMabcdef1234567890ab",
                "reduceOnly": True,
            }]
            return {
                "retCode": 110025,
                "retMsg": "position idx not match position mode / no position",
            }

        adapter._trade_ws_request = fake_trade_request

        order = await adapter.place_market_order("BTCUSDT", "SELL", 0.25, reduce_only=True)

        assert order.status == "NO_POSITION"
        assert getattr(order, "_source", "") == "WS"

    asyncio.run(scenario())


def test_get_income_history_maps_transaction_log_to_binance_style_rows(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSession({
            "retCode": 0,
            "result": {
                "list": [
                    {
                        "symbol": "BTCUSDT",
                        "cashFlow": "12.5",
                        "fee": "0.8",
                        "funding": "1.2",
                    },
                    {
                        "symbol": "ETHUSDT",
                        "cashFlow": "7.0",
                        "fee": "0.2",
                        "funding": "-0.1",
                    },
                ]
            },
        })
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        rows = await adapter.get_income_history("BTCUSDT", start_time_ms=1710000000000)

        assert rows == [
            {"incomeType": "REALIZED_PNL", "income": 12.5},
            {"incomeType": "COMMISSION", "income": -0.8},
            {"incomeType": "FUNDING_FEE", "income": 1.2},
        ]

    asyncio.run(scenario())


def test_get_income_history_caps_limit_and_passes_usdt_currency(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSession({
            "retCode": 0,
            "result": {"list": []},
        })
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        await adapter.get_income_history("BTCUSDT", start_time_ms=1710000000000, limit=100)

        first_call = adapter._session.calls[0]
        first_params = dict(first_call["params"])
        assert first_call["url"].endswith("/v5/account/transaction-log")
        assert first_params["limit"] == "50"
        assert first_params["currency"] == "USDT"
        assert first_params["endTime"] == "1700000000123"

    asyncio.run(scenario())


def test_get_income_history_falls_back_to_closed_pnl_when_transaction_log_has_no_trade_values(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSequenceSession([
            {
                "retCode": 0,
                "result": {
                    "list": [
                        {
                            "symbol": "BTCUSDT",
                            "cashFlow": "0",
                            "fee": "0",
                            "funding": "0",
                        }
                    ]
                },
            },
            {
                "retCode": 0,
                "result": {
                    "list": [
                        {
                            "symbol": "BTCUSDT",
                            "closedPnl": "3.4",
                            "openFee": "0.1",
                            "closeFee": "0.2",
                        }
                    ]
                },
            },
        ])
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        rows = await adapter.get_income_history("BTCUSDT", start_time_ms=1710000000000)

        assert rows[0] == {"incomeType": "REALIZED_PNL", "income": 3.4}
        assert rows[1]["incomeType"] == "COMMISSION"
        assert rows[1]["income"] == pytest.approx(-0.3)
        assert adapter._session.calls[1]["url"].endswith("/v5/position/closed-pnl")

    asyncio.run(scenario())


def test_signed_request_resyncs_and_retries_on_timestamp_error(monkeypatch):
    async def scenario():
        adapter = BybitAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = _FakeSequenceSession([
            {
                "retCode": 10002,
                "retMsg": "invalid request, please check your server timestamp or recv_window param",
            },
            {
                "retCode": 0,
                "retMsg": "OK",
                "result": {"list": []},
            },
        ])
        monkeypatch.setattr("core.exchanges.bybit.time.time", lambda: 1700000000.123)

        sync_calls = 0

        async def fake_sync():
            nonlocal sync_calls
            sync_calls += 1

        adapter._sync_server_time = fake_sync

        response = await adapter._signed_request(
            "GET",
            "/v5/account/transaction-log",
            params={
                "accountType": "UNIFIED",
                "category": "linear",
                "startTime": "1710000000000",
                "endTime": "1710000009999",
                "limit": "50",
                "currency": "USDT",
            },
        )

        assert response["retCode"] == 0
        assert sync_calls == 1
        assert len(adapter._session.calls) == 2

    asyncio.run(scenario())
