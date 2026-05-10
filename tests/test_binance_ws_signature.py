import asyncio
import hashlib
import hmac
from urllib.parse import urlencode

from core.exchanges.binance import BinanceAdapter
from storage.models import OrderResult


class _DummyWs:
    def __init__(self, adapter: BinanceAdapter):
        self.adapter = adapter
        self.last_payload = None
        self.result_payload = {"ok": True}

    async def send_json(self, payload: dict):
        self.last_payload = payload
        req_id = payload["id"]
        fut = self.adapter._ws_api_responses[req_id]
        if not fut.done():
            fut.set_result({"id": req_id, "result": self.result_payload})


class _JsonResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status = status

    async def json(self):
        return self._payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


def _expected_signature(secret: str, params: dict, sort_keys: bool = False) -> str:
    query = urlencode(sorted(params.items())) if sort_keys else urlencode(params)
    return hmac.new(
        secret.encode("utf-8"),
        query.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def test_ws_order_signature_includes_api_key(monkeypatch):
    async def scenario():
        adapter = BinanceAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")

        async def fake_ensure_ws_api():
            return None

        dummy_ws = _DummyWs(adapter)
        adapter._ws_api = dummy_ws
        monkeypatch.setattr(adapter, "_ensure_ws_api", fake_ensure_ws_api)
        monkeypatch.setattr("core.exchanges.binance.time.time", lambda: 1700000000.123)

        await adapter._ws_api_request(
            "order.place",
            {
                "symbol": "STOUSDT",
                "side": "SELL",
                "type": "LIMIT",
                "timeInForce": "GTC",
                "price": "0.35000",
                "quantity": "50",
            },
        )

        sent = dummy_ws.last_payload
        assert sent is not None
        params = sent["params"]
        assert params["apiKey"] == "test_api_key"

        payload_for_signature = {
            "symbol": "STOUSDT",
            "side": "SELL",
            "type": "LIMIT",
            "timeInForce": "GTC",
            "price": "0.35000",
            "quantity": "50",
            "apiKey": "test_api_key",
            "recvWindow": 10000,
            "timestamp": 1700000000123,
        }
        expected = _expected_signature(
            "test_api_secret", payload_for_signature, sort_keys=True
        )
        assert params["signature"] == expected

    asyncio.run(scenario())


def test_rest_signature_matches_sent_param_order(monkeypatch):
    adapter = BinanceAdapter()
    adapter.set_credentials("test_api_key", "test_api_secret")
    monkeypatch.setattr("core.exchanges.binance.time.time", lambda: 1700000000.123)

    signed = adapter._sign({"symbol": "STOUSDT", "marginType": "CROSSED"})
    payload_for_signature = {k: v for k, v in signed.items() if k != "signature"}
    expected = _expected_signature("test_api_secret", payload_for_signature)

    assert signed["signature"] == expected


def test_sync_server_time_uses_request_midpoint(monkeypatch):
    class FakeSession:
        closed = False

        def get(self, url, timeout=None, **kwargs):
            return _JsonResponse({"serverTime": 1700000000600})

    async def scenario():
        adapter = BinanceAdapter()
        adapter._session = FakeSession()
        times = iter([1700000000.000, 1700000000.200])
        monkeypatch.setattr("core.exchanges.binance.time.time", lambda: next(times))

        await adapter.sync_time()

        assert adapter.get_time_offset_ms() == 500
        assert adapter.get_clock_diagnostics()["sync_rtt_ms"] == 200
        assert adapter.get_clock_diagnostics()["server_time_ms"] == 1700000000600

    asyncio.run(scenario())


def test_sign_applies_time_offset_and_recv_window(monkeypatch):
    adapter = BinanceAdapter()
    adapter.set_credentials("test_api_key", "test_api_secret")
    adapter._time_offset_ms = 2500
    monkeypatch.setattr("core.exchanges.binance.time.time", lambda: 1700000000.0)

    signed = adapter._sign({"symbol": "BTCUSDT"})

    assert signed["timestamp"] == 1700000002500
    assert signed["recvWindow"] == 10000


def test_cancel_all_orders_uses_rest_delete(monkeypatch):
    class FakeResponse:
        status = 200

        async def text(self):
            return "{}"

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class FakeSession:
        def __init__(self):
            self.called_url = None
            self.called_params = None
            self.called_headers = None

        def delete(self, url, params=None, headers=None, **kwargs):
            self.called_url = url
            self.called_params = params
            self.called_headers = headers
            return FakeResponse()

    async def scenario():
        adapter = BinanceAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = FakeSession()
        monkeypatch.setattr("core.exchanges.binance.time.time", lambda: 1700000000.0)

        ok = await adapter.cancel_all_orders("STOUSDT")

        assert ok is True
        assert adapter._session.called_url.endswith("/fapi/v1/allOpenOrders")
        assert adapter._session.called_params["symbol"] == "STOUSDT"
        assert adapter._session.called_headers["X-MBX-APIKEY"] == "test_api_key"

    asyncio.run(scenario())


def test_emergency_flatten_uses_blind_cancel_and_market_close():
    async def scenario():
        adapter = BinanceAdapter()
        calls = []

        async def fake_cancel(symbol: str):
            calls.append(("cancel", symbol))
            return True

        async def fake_market_close(symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
            calls.append(("close", symbol, side, quantity))
            return OrderResult(order_id="1", status="FILLED")

        adapter.cancel_all_orders = fake_cancel
        adapter.market_close = fake_market_close

        result = await adapter.emergency_flatten(
            symbol_quantities={"STOUSDT": 28.0}
        )

        assert result["cancelled_symbols"] == 1
        assert result["closed_positions"] == 1
        assert result["errors"] == []
        assert ("cancel", "STOUSDT") in calls
        assert ("close", "STOUSDT", "BUY", 28.0) in calls
        assert ("close", "STOUSDT", "SELL", 28.0) in calls

    asyncio.run(scenario())


def test_prepare_trading_channel_calls_ws_connect(monkeypatch):
    async def scenario():
        adapter = BinanceAdapter()
        called = {"value": 0}

        async def fake_ensure_ws_api():
            called["value"] += 1

        monkeypatch.setattr(adapter, "_ensure_ws_api", fake_ensure_ws_api)

        await adapter.prepare_trading_channel("STOUSDT")
        assert called["value"] == 1

    asyncio.run(scenario())


def test_ws_api_connected_log_includes_explicit_exchange_time(monkeypatch):
    async def scenario():
        captured = []
        adapter = BinanceAdapter()

        class FakeSession:
            async def ws_connect(self, url, **kwargs):
                return _DummyWs(adapter)

        def fake_info(message: str, *args, **kwargs):
            rendered = message % args if args else message
            captured.append((rendered, kwargs.get("extra")))

        adapter._session = FakeSession()
        adapter._time_offset_ms = 900
        monkeypatch.setattr("core.exchanges.binance.time.time", lambda: 1700000000.0)
        monkeypatch.setattr("core.exchanges.binance.logger.info", fake_info)

        await adapter._ensure_ws_api()

        assert captured
        connected = next(item for item in captured if item[0] == "Binance WS API connected")
        assert connected[1] == {"exchange_time_ms": 1700000000900}

    asyncio.run(scenario())


def test_market_close_uses_string_reduce_only_for_ws_signature(monkeypatch):
    async def scenario():
        adapter = BinanceAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")

        async def fake_ensure_ws_api():
            return None

        dummy_ws = _DummyWs(adapter)
        adapter._ws_api = dummy_ws
        monkeypatch.setattr(adapter, "_ensure_ws_api", fake_ensure_ws_api)
        monkeypatch.setattr("core.exchanges.binance.time.time", lambda: 1700000000.123)

        await adapter.market_close("STOUSDT", "BUY", 28.0)

        sent = dummy_ws.last_payload
        assert sent is not None
        params = sent["params"]
        assert params["reduceOnly"] == "true"
        assert params["newClientOrderId"].startswith("FSNPM")

        payload_for_signature = {k: v for k, v in params.items() if k != "signature"}
        expected = _expected_signature(
            "test_api_secret", payload_for_signature, sort_keys=True
        )
        assert params["signature"] == expected

    asyncio.run(scenario())


def test_market_close_falls_back_to_rest_on_ws_signature_error(monkeypatch):
    class FakeResponse:
        status = 200

        async def text(self):
            return '{"orderId": "123", "status": "FILLED", "avgPrice": "0.5", "executedQty": "28", "updateTime": 1700000000123}'

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class FakeSession:
        def __init__(self):
            self.called = False
            self.url = None
            self.params = None
            self.headers = None

        def post(self, url, params=None, headers=None, **kwargs):
            self.called = True
            self.url = url
            self.params = params
            self.headers = headers
            return FakeResponse()

    async def scenario():
        adapter = BinanceAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")
        adapter._session = FakeSession()

        async def fake_ws_request(method: str, params: dict, timeout: float = 5.0):
            return {"error": {"code": -1022, "msg": "Signature for this request is not valid."}}

        monkeypatch.setattr(adapter, "_ws_api_request", fake_ws_request)
        monkeypatch.setattr("core.exchanges.binance.time.time", lambda: 1700000000.123)

        result = await adapter.market_close("STOUSDT", "BUY", 28.0)

        assert adapter._session.called is True
        assert adapter._session.url.endswith("/fapi/v1/order")
        assert adapter._session.params["reduceOnly"] == "true"
        assert result.status == "FILLED"
        assert result.order_id == "123"

    asyncio.run(scenario())


def test_market_close_reduce_only_reject_is_silent_when_suppressed(monkeypatch):
    async def scenario():
        adapter = BinanceAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")

        async def fake_ws_request(method: str, params: dict, timeout: float = 5.0):
            return {"error": {"code": -2022, "msg": "ReduceOnly Order is rejected."}}

        monkeypatch.setattr(adapter, "_ws_api_request", fake_ws_request)

        result = await adapter.market_close(
            "STOUSDT", "BUY", 28.0, suppress_reduceonly_reject_log=True
        )
        assert result.status == "NO_POSITION"

    asyncio.run(scenario())


def test_place_limit_order_does_not_submit_rest_when_ws_succeeds(monkeypatch):
    async def scenario():
        adapter = BinanceAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")

        calls = {"ws": 0, "rest": 0}

        async def fake_ws(base_params: dict, is_market_close: bool = False, suppress: bool = False):
            calls["ws"] += 1
            return OrderResult(order_id="ws-1", status="NEW")

        async def fake_rest(base_params: dict, is_market_close: bool = False, suppress: bool = False):
            calls["rest"] += 1
            return OrderResult(order_id="rest-1", status="NEW")

        async def fake_lookup(symbol: str, client_order_id: str):
            return None

        monkeypatch.setattr(adapter, "_place_order_ws", fake_ws)
        monkeypatch.setattr(adapter, "_place_order_rest", fake_rest)
        monkeypatch.setattr(adapter, "_get_order_by_client_order_id", fake_lookup, raising=False)

        result = await adapter.place_limit_order("STOUSDT", "SELL", 0.5, 28.0)

        assert result.order_id == "ws-1"
        assert calls == {"ws": 1, "rest": 0}

    asyncio.run(scenario())


def test_ws_api_request_logs_send_and_ack_markers(monkeypatch):
    async def scenario():
        adapter = BinanceAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")

        log_messages = []

        def fake_info(message: str, *args):
            log_messages.append(message % args if args else message)

        async def fake_ensure_ws_api():
            return None

        dummy_ws = _DummyWs(adapter)
        dummy_ws.result_payload = {
            "orderId": "123",
            "status": "NEW",
            "updateTime": 1700000000456,
            "transactTime": 1700000000345,
        }
        adapter._ws_api = dummy_ws
        monkeypatch.setattr(adapter, "_ensure_ws_api", fake_ensure_ws_api)
        monkeypatch.setattr("core.exchanges.binance.logger.info", fake_info)
        monkeypatch.setattr("core.exchanges.binance.time.time", lambda: 1700000000.123)

        await adapter._ws_api_request(
            "order.place",
            {
                "symbol": "STOUSDT",
                "side": "SELL",
                "type": "LIMIT",
                "timeInForce": "GTC",
                "price": "0.35000",
                "quantity": "50",
                "newClientOrderId": "FSNPRTEST123",
            },
        )

        assert any("WS_API_SEND" in msg for msg in log_messages)
        assert any("WS_API_ACK" in msg for msg in log_messages)
        assert any("exchange_update_ms=1700000000456" in msg for msg in log_messages if "WS_API_ACK" in msg)
        assert any("transact_ms=1700000000345" in msg for msg in log_messages if "WS_API_ACK" in msg)

    asyncio.run(scenario())


def test_place_limit_order_recovers_existing_order_by_client_id_before_rest_fallback(monkeypatch):
    async def scenario():
        adapter = BinanceAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")

        calls = {"ws": 0, "rest": 0, "lookup": 0}

        async def fake_ws(base_params: dict, is_market_close: bool = False, suppress: bool = False):
            calls["ws"] += 1
            return OrderResult(order_id="", status="ERROR")

        async def fake_rest(base_params: dict, is_market_close: bool = False, suppress: bool = False):
            calls["rest"] += 1
            return OrderResult(order_id="rest-1", status="NEW")

        async def fake_lookup(symbol: str, client_order_id: str):
            calls["lookup"] += 1
            return OrderResult(order_id="existing-1", status="FILLED", filled_price=0.5, filled_qty=28.0)

        monkeypatch.setattr(adapter, "_place_order_ws", fake_ws)
        monkeypatch.setattr(adapter, "_place_order_rest", fake_rest)
        monkeypatch.setattr(adapter, "_get_order_by_client_order_id", fake_lookup, raising=False)

        result = await adapter.place_limit_order("STOUSDT", "SELL", 0.5, 28.0)

        assert result.order_id == "existing-1"
        assert result.status == "FILLED"
        assert calls == {"ws": 1, "rest": 0, "lookup": 1}

    asyncio.run(scenario())


def test_submit_order_with_fallback_logs_lookup_hit(monkeypatch):
    async def scenario():
        adapter = BinanceAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")

        log_messages = []

        def fake_warning(message: str, *args):
            log_messages.append(message % args if args else message)

        async def fake_ws(base_params: dict, is_market_close: bool = False, suppress: bool = False):
            return OrderResult(order_id="", status="ERROR")

        async def fake_lookup(symbol: str, client_order_id: str):
            return OrderResult(
                order_id="existing-1",
                status="FILLED",
                filled_price=0.5,
                filled_qty=28.0,
                exchange_update_time=1700000000456,
            )

        monkeypatch.setattr(adapter, "_place_order_ws", fake_ws)
        monkeypatch.setattr(adapter, "_get_order_by_client_order_id", fake_lookup, raising=False)
        monkeypatch.setattr("core.exchanges.binance.logger.warning", fake_warning)

        result = await adapter.place_limit_order("STOUSDT", "SELL", 0.5, 28.0)

        assert result.order_id == "existing-1"
        assert any("ORDER_LOOKUP_HIT" in msg for msg in log_messages)
        assert any("exchange_update_ms=1700000000456" in msg for msg in log_messages if "ORDER_LOOKUP_HIT" in msg)

    asyncio.run(scenario())


def test_market_close_does_not_submit_rest_when_ws_succeeds(monkeypatch):
    async def scenario():
        adapter = BinanceAdapter()
        adapter.set_credentials("test_api_key", "test_api_secret")

        calls = {"ws": 0, "rest": 0}

        async def fake_ws(base_params: dict, is_market_close: bool = False, suppress: bool = False):
            calls["ws"] += 1
            return OrderResult(order_id="ws-close-1", status="FILLED", filled_price=0.5, filled_qty=28.0)

        async def fake_rest(base_params: dict, is_market_close: bool = False, suppress: bool = False):
            calls["rest"] += 1
            return OrderResult(order_id="rest-close-1", status="FILLED", filled_price=0.5, filled_qty=28.0)

        async def fake_lookup(symbol: str, client_order_id: str):
            return None

        monkeypatch.setattr(adapter, "_place_order_ws", fake_ws)
        monkeypatch.setattr(adapter, "_place_order_rest", fake_rest)
        monkeypatch.setattr(adapter, "_get_order_by_client_order_id", fake_lookup, raising=False)

        result = await adapter.market_close("STOUSDT", "BUY", 28.0)

        assert result.order_id == "ws-close-1"
        assert calls == {"ws": 1, "rest": 0}

    asyncio.run(scenario())


def test_emergency_flatten_ignores_no_position_rejects():
    async def scenario():
        adapter = BinanceAdapter()

        async def fake_cancel(symbol: str):
            return True

        async def fake_market_close(symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
            return OrderResult(order_id="", status="NO_POSITION")

        adapter.cancel_all_orders = fake_cancel
        adapter.market_close = fake_market_close

        result = await adapter.emergency_flatten(symbol_quantities={"STOUSDT": 28.0})
        assert result["cancelled_symbols"] == 1
        assert result["closed_positions"] == 0
        assert result["errors"] == []

    asyncio.run(scenario())
