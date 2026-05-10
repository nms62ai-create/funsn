import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import main


class _FakeWs:
    def __init__(self):
        self.responses = []

    async def send_json(self, payload: dict):
        self.responses.append(payload)


class _FakeVault:
    def __init__(self, path):
        self.path = path


class _FakeDb:
    def __init__(self, path, vault):
        self.path = path
        self.vault = vault
        self.settings = {}
        self.api_keys = {}

    async def connect(self):
        return None

    async def close(self):
        return None

    async def get_api_keys(self, exchange: str):
        return None

    async def get_setting(self, key: str, default: str = "") -> str:
        return self.settings.get(key, default)


class _FakeAuthManager:
    def __init__(self, db):
        self.db = db

    async def ensure_default_user(self):
        return None


class _BaseFakeExchange:
    def __init__(self, name: str):
        self.name = name
        self.connected = False

    async def connect(self):
        self.connected = True

    async def disconnect(self):
        self.connected = False

    def set_credentials(self, public_key: str, secret_key: str):
        return None

    @property
    def has_credentials(self):
        return False

    def get_status(self):
        return {
            "exchange": self.name,
            "connected": self.connected,
            "has_credentials": False,
        }


class _FakeBinanceAdapter(_BaseFakeExchange):
    def __init__(self):
        super().__init__("binance")


class _FakeBybitAdapter(_BaseFakeExchange):
    def __init__(self):
        super().__init__("bybit")


class _FakeFundingMonitor:
    def __init__(self, exchanges):
        self.exchanges = exchanges
        self.threshold = -0.004
        self._callbacks = []
        self.started = False

    def subscribe(self, callback):
        self._callbacks.append(callback)

    async def start(self):
        self.started = True

    async def stop(self):
        self.started = False

    def get_current_rates(self):
        return []

    def get_latest_rate(self, exchange: str, symbol: str):
        return None

    def get_exchanges_status(self):
        return [exchange.get_status() for exchange in self.exchanges.values()]


class _FakeObservationService:
    def __init__(self, db, exchanges):
        self.db = db
        self.exchanges = exchanges

    async def handle_funding_rates(self, rates):
        return None

    async def stop(self):
        return None


class _FakeTaskManager:
    def __init__(self, exchanges, db):
        self.exchanges = exchanges
        self.db = db

    def set_log_callback(self, callback):
        self.log_callback = callback

    def set_status_callback(self, callback):
        self.status_callback = callback

    def set_entry_funding_rate_lookup(self, callback):
        self.lookup = callback

    def get_active_tasks(self):
        return []

    async def stop_all(self):
        return None


class _FakeNotifier:
    def __init__(self, bot_token="", chat_id=""):
        self.bot_token = bot_token
        self.chat_id = chat_id
        self.is_enabled = False
        self.commands = {}

    def on_command(self, command, handler):
        self.commands[command] = handler

    async def start(self):
        return None

    async def stop(self):
        return None


class _FakeSpreadProvider:
    def __init__(self, adapter):
        self.adapter = adapter


class _FakeSpreadHistoryProvider:
    def __init__(self, adapter):
        self.adapter = adapter


class _FakeSpreadRepository:
    def __init__(self, db):
        self.db = db


class _FakeMatcher:
    pass


class _FakeTracker:
    pass


class _FakeAggregator:
    def __init__(self, timeframes=("1m", "5m", "15m", "1h", "4h")):
        self.timeframes = timeframes


class _FakeSpreadMonitor:
    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.started = False
        self.stopped = False
        self.threshold_pct = 0.6
        self.set_threshold_calls = []

    @property
    def is_started(self):
        return self.started

    async def start(self):
        self.started = True

    async def stop(self):
        self.started = False
        self.stopped = True

    async def get_overview(self):
        return [{
            "canonical_symbol": "BTCUSDT",
            "duration_seconds": 61,
            "display_spread_pct": 1.25,
            "display_abs_spread_pct": 1.25,
            "trade_action": "SELL_SPREAD",
            "spread_direction": "LONG_BINANCE_SHORT_BYBIT",
            "is_positive_direction": True,
        }]

    async def get_live_overview(self, limit: int = 100):
        return [{
            "canonical_symbol": "ETHUSDT",
            "duration_seconds": 0,
            "is_qualified": False,
            "display_spread_pct": -0.82,
            "display_abs_spread_pct": 0.82,
            "trade_action": "BUY_SPREAD",
            "spread_direction": "LONG_BYBIT_SHORT_BINANCE",
            "is_positive_direction": False,
        }]

    async def get_history(self, canonical_symbol: str, timeframe: str, limit: int = 200):
        return {
            "canonical_symbol": canonical_symbol,
            "timeframe": timeframe,
            "candles": [{"bucket_start_ts": "2026-04-13T12:00:00+00:00"}],
            "stats": {},
        }

    async def get_symbol_details(self, canonical_symbol: str, timeframe: str = "5m", limit: int = 200):
        return {
            "canonical_symbol": canonical_symbol,
            "raw_spread_pct": 0.64,
            "analytics": {
                "timeframe": timeframe,
            },
        }

    async def set_threshold(self, value: float):
        self.set_threshold_calls.append(value)
        self.threshold_pct = value


class _FakeSpreadChartService:
    def __init__(self, repository=None, binance_history_provider=None, bybit_history_provider=None, now_provider=None):
        self.repository = repository
        self.binance_history_provider = binance_history_provider
        self.bybit_history_provider = bybit_history_provider
        self.now_provider = now_provider

    async def get_chart(
        self,
        canonical_symbol: str,
        resolution: str,
        range_key: str,
        from_ts: str | None = None,
        to_ts: str | None = None,
    ):
        return {
            "canonical_symbol": canonical_symbol,
            "resolution": resolution,
            "range": range_key,
            "window": {
                "from_ts": from_ts or "2026-04-14T00:00:00+00:00",
                "to_ts": to_ts or "2026-04-14T23:59:59+00:00",
                "source": "cache",
            },
            "live_state": {
                "is_live": True,
                "can_jump_to_now": False,
            },
            "series": {
                "prices": {
                    "binance": [["2026-04-14T12:00:00+00:00", 65000.0]],
                    "bybit": [["2026-04-14T12:00:00+00:00", 65100.0]],
                },
                "spread": {
                    "raw": [["2026-04-14T12:00:00+00:00", 0.15]],
                    "exec_lb_sb": [["2026-04-14T12:00:00+00:00", 0.12]],
                    "exec_lby_sbn": [["2026-04-14T12:00:00+00:00", -0.18]],
                    "z_score": [["2026-04-14T12:00:00+00:00", 1.2]],
                    "std_bands": {
                        "pos_1": [["2026-04-14T12:00:00+00:00", 0.2]],
                        "neg_1": [["2026-04-14T12:00:00+00:00", -0.2]],
                        "pos_2": [["2026-04-14T12:00:00+00:00", 0.4]],
                        "neg_2": [["2026-04-14T12:00:00+00:00", -0.4]],
                    },
                },
            },
            "stats": {
                "sample_count": 1,
            },
            "warnings": [],
        }


class _FakeSpreadLiveBridge:
    def __init__(self, *args, **kwargs):
        self.args = args
        self.kwargs = kwargs
        self.connected_symbol = None
        self.disconnect_count = 0

    @property
    def state_payload(self):
        return {
            "canonical_symbol": self.connected_symbol,
            "connection_state": "Connected" if self.connected_symbol else "Disconnected",
            "is_valid": bool(self.connected_symbol),
            "is_stale": False,
            "trade_action": "SELL_SPREAD" if self.connected_symbol else None,
            "display_spread_pct": 0.52 if self.connected_symbol else None,
        }

    async def connect(self, canonical_symbol: str):
        self.connected_symbol = canonical_symbol
        return self.state_payload

    async def disconnect(self):
        self.disconnect_count += 1
        self.connected_symbol = None
        return self.state_payload


class _FakeSpreadExecutionService:
    def __init__(self, repository=None, exchanges=None):
        self.repository = repository
        self.exchanges = exchanges or {}
        self.positions = []
        self.history = []
        self.prewarm_calls = []

    async def prewarm_symbol(self, canonical_symbol: str):
        self.prewarm_calls.append(canonical_symbol)

    async def open_position(self, payload: dict):
        position = {
            "id": "spread-pos-1",
            "canonical_symbol": payload.get("canonical_symbol", "BTCUSDT"),
            "status": "OPEN",
            "direction": payload.get("direction", "BUY_SPREAD"),
            "gross_unrealized_pnl": 0.0,
            "total_fees": 0.0,
            "net_pnl": 0.0,
            "legs": [
                {"exchange": "binance", "close_order_id": None},
                {"exchange": "bybit", "close_order_id": None},
            ],
        }
        self.positions = [position]
        return position

    async def close_position(self, position_id: str, **kwargs):
        close_failed = {
            "id": position_id,
            "canonical_symbol": "BTCUSDT",
            "status": "CLOSE_FAILED",
            "direction": "BUY_SPREAD",
            "realized_pnl": 12.0,
            "total_fees": 1.1,
            "net_pnl": 10.9,
            "legs": [
                {"exchange": "binance", "close_order_id": "bn-close", "status": "CLOSED"},
                {"exchange": "bybit", "close_order_id": None, "status": "ERROR"},
            ],
        }
        self.positions = [close_failed]
        self.history = []
        return close_failed

    async def get_active_positions(self):
        return list(self.positions)

    async def get_position_history(self, limit: int = 50):
        return list(self.history)[:limit]

    async def recover_position(self, position_id: str):
        recovered = {
            "id": position_id,
            "canonical_symbol": "BTCUSDT",
            "status": "CLOSED",
            "direction": "BUY_SPREAD",
            "realized_pnl": 9.0,
            "total_fees": 1.0,
            "net_pnl": 8.0,
            "legs": [
                {"exchange": "binance", "close_order_id": "bn-close"},
                {"exchange": "bybit", "close_order_id": "by-recover-close"},
            ],
        }
        self.positions = []
        self.history = [recovered]
        return recovered


ROOT = Path(__file__).resolve().parent.parent


def _reset_main_state():
    main.vault = None
    main.db = None
    main.auth = None
    main.funding_monitor = None
    main.task_manager = None
    main.notifier = None
    main.lc_observer_service = None
    main.spread_monitor = None
    if hasattr(main, "spread_chart_service"):
        main.spread_chart_service = None
    if hasattr(main, "spread_live_bridge"):
        main.spread_live_bridge = None
    if hasattr(main, "spread_warm_pool"):
        main.spread_warm_pool = None
    if hasattr(main, "spread_execution_service"):
        main.spread_execution_service = None
    if hasattr(main, "spread_execution_refresh_task"):
        main.spread_execution_refresh_task = None
    main.exchanges = {}
    main.ws_clients = set()


def test_on_startup_initializes_spread_monitor(monkeypatch):
    async def scenario():
        _reset_main_state()
        monkeypatch.setattr(main, "KeyVault", _FakeVault)
        monkeypatch.setattr(main, "Database", _FakeDb)
        monkeypatch.setattr(main, "AuthManager", _FakeAuthManager)
        monkeypatch.setattr(main, "BinanceAdapter", _FakeBinanceAdapter)
        monkeypatch.setattr(main, "BybitAdapter", _FakeBybitAdapter, raising=False)
        monkeypatch.setattr(main, "FundingMonitor", _FakeFundingMonitor)
        monkeypatch.setattr(main, "FundingObservationService", _FakeObservationService)
        monkeypatch.setattr(main, "TaskManager", _FakeTaskManager)
        monkeypatch.setattr(main, "TelegramNotifier", _FakeNotifier)
        monkeypatch.setattr(main, "BinanceSpreadProvider", _FakeSpreadProvider, raising=False)
        monkeypatch.setattr(main, "BybitSpreadProvider", _FakeSpreadProvider, raising=False)
        monkeypatch.setattr(main, "BinanceSpreadHistoryProvider", _FakeSpreadHistoryProvider, raising=False)
        monkeypatch.setattr(main, "BybitSpreadHistoryProvider", _FakeSpreadHistoryProvider, raising=False)
        monkeypatch.setattr(main, "SpreadRepository", _FakeSpreadRepository, raising=False)
        monkeypatch.setattr(main, "SpreadSymbolMatcher", _FakeMatcher, raising=False)
        monkeypatch.setattr(main, "SpreadEventTracker", _FakeTracker, raising=False)
        monkeypatch.setattr(main, "SpreadAggregator", _FakeAggregator, raising=False)
        monkeypatch.setattr(main, "SpreadMonitor", _FakeSpreadMonitor, raising=False)
        monkeypatch.setattr(main, "SpreadChartService", _FakeSpreadChartService, raising=False)
        monkeypatch.setattr(main, "SpreadLiveBridge", _FakeSpreadLiveBridge, raising=False)
        monkeypatch.setattr(main, "SpreadExecutionService", _FakeSpreadExecutionService, raising=False)

        await main.on_startup(object())

        assert main.spread_monitor is not None
        assert main.spread_monitor.started is False
        assert main.spread_chart_service is not None
        assert main.spread_live_bridge is not None
        assert main.spread_execution_service is not None
        assert isinstance(main.spread_chart_service.repository, _FakeSpreadRepository)
        assert isinstance(main.spread_chart_service.binance_history_provider, _FakeSpreadHistoryProvider)
        assert isinstance(main.spread_chart_service.bybit_history_provider, _FakeSpreadHistoryProvider)
        assert main.spread_monitor.kwargs["poll_interval_seconds"] <= 2.0
        assert main.spread_live_bridge.kwargs["throttle_ms"] <= 100

        await main.on_shutdown(object())
        assert main.spread_monitor.stopped is True

    asyncio.run(scenario())


def test_seed_spread_live_snapshot_prefers_warm_pool_seed(monkeypatch):
    async def scenario():
        _reset_main_state()
        monkeypatch.setattr(main, "KeyVault", _FakeVault)
        monkeypatch.setattr(main, "Database", _FakeDb)
        monkeypatch.setattr(main, "AuthManager", _FakeAuthManager)
        monkeypatch.setattr(main, "BinanceAdapter", _FakeBinanceAdapter)
        monkeypatch.setattr(main, "BybitAdapter", _FakeBybitAdapter, raising=False)
        monkeypatch.setattr(main, "FundingMonitor", _FakeFundingMonitor)
        monkeypatch.setattr(main, "FundingObservationService", _FakeObservationService)
        monkeypatch.setattr(main, "TaskManager", _FakeTaskManager)
        monkeypatch.setattr(main, "TelegramNotifier", _FakeNotifier)
        monkeypatch.setattr(main, "BinanceSpreadProvider", _FakeSpreadProvider, raising=False)
        monkeypatch.setattr(main, "BybitSpreadProvider", _FakeSpreadProvider, raising=False)
        monkeypatch.setattr(main, "BinanceSpreadHistoryProvider", _FakeSpreadHistoryProvider, raising=False)
        monkeypatch.setattr(main, "BybitSpreadHistoryProvider", _FakeSpreadHistoryProvider, raising=False)
        monkeypatch.setattr(main, "SpreadRepository", _FakeSpreadRepository, raising=False)
        monkeypatch.setattr(main, "SpreadSymbolMatcher", _FakeMatcher, raising=False)
        monkeypatch.setattr(main, "SpreadEventTracker", _FakeTracker, raising=False)
        monkeypatch.setattr(main, "SpreadAggregator", _FakeAggregator, raising=False)
        monkeypatch.setattr(main, "SpreadMonitor", _FakeSpreadMonitor, raising=False)
        monkeypatch.setattr(main, "SpreadChartService", _FakeSpreadChartService, raising=False)
        monkeypatch.setattr(main, "SpreadLiveBridge", _FakeSpreadLiveBridge, raising=False)

        await main.on_startup(object())
        warm_snapshot = SimpleNamespace(canonical_symbol="ETHUSDT", marker="warm")
        main.spread_warm_pool = SimpleNamespace(
            get_seed_snapshot=lambda canonical_symbol: warm_snapshot if canonical_symbol == "ETHUSDT" else None,
        )

        seed_snapshot_provider = main.spread_live_bridge.kwargs["seed_snapshot_provider"]

        assert await seed_snapshot_provider("ETHUSDT") is warm_snapshot

        await main.on_shutdown(object())

    asyncio.run(scenario())


def test_handle_ws_message_supports_spread_commands(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.spread_monitor = _FakeSpreadMonitor()
        main.spread_live_bridge = _FakeSpreadLiveBridge()
        main.spread_execution_service = _FakeSpreadExecutionService()

        ws = _FakeWs()
        await main.handle_ws_message(ws, json.dumps({"type": "start_spread_scanner", "data": {}}))
        await main.handle_ws_message(ws, json.dumps({"type": "stop_spread_scanner", "data": {}}))
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "connect_spread_ws", "data": {"canonical_symbol": "ETHUSDT"}}),
        )
        await main.handle_ws_message(ws, json.dumps({"type": "disconnect_spread_ws", "data": {}}))
        await main.handle_ws_message(ws, json.dumps({"type": "get_spread_overview", "data": {}}))
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "get_spread_history", "data": {"canonical_symbol": "BTCUSDT", "timeframe": "5m"}}),
        )
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "get_spread_symbol_details", "data": {"canonical_symbol": "BTCUSDT"}}),
        )
        await main.handle_ws_message(ws, json.dumps({"type": "get_spread_settings", "data": {}}))
        await main.handle_ws_message(ws, json.dumps({"type": "set_spread_threshold", "data": {"threshold": 0.8}}))
        await asyncio.sleep(0)

        started_payload = next(payload for payload in ws.responses if payload["type"] == "spread_scanner_started")
        overview_payload = next(payload for payload in ws.responses if payload["type"] == "spread_overview_update")
        connected_payload = next(payload for payload in ws.responses if payload["type"] == "spread_ws_connected")
        disconnected_payload = next(payload for payload in ws.responses if payload["type"] == "spread_ws_disconnected")
        response_types = [payload["type"] for payload in ws.responses]

        assert "spread_scanner_started" in response_types
        assert "spread_scanner_stopped" in response_types
        assert "spread_ws_connected" in response_types
        assert "spread_ws_disconnected" in response_types
        assert "spread_overview_update" in response_types
        assert "spread_history_response" in response_types
        assert "spread_symbol_details" in response_types
        assert "spread_settings" in response_types
        assert overview_payload["data"]["items"] == []
        assert started_payload["data"]["live_items"][0]["display_spread_pct"] == -0.82
        assert started_payload["data"]["live_items"][0]["trade_action"] == "BUY_SPREAD"
        assert connected_payload["data"]["canonical_symbol"] == "ETHUSDT"
        assert connected_payload["data"]["connection_state"] == "Connected"
        assert disconnected_payload["data"]["connection_state"] == "Disconnected"
        assert main.spread_monitor.set_threshold_calls == [0.8]
        assert main.spread_monitor.started is False
        assert main.spread_execution_service.prewarm_calls == ["ETHUSDT"]

    asyncio.run(scenario())


def test_build_spread_overview_payload_reports_idle_scanner():
    async def scenario():
        _reset_main_state()
        main.spread_monitor = _FakeSpreadMonitor()
        main.spread_live_bridge = _FakeSpreadLiveBridge()

        payload = await main.build_spread_overview_payload()

        assert payload["items"] == []
        assert payload["qualified_items"] == []
        assert payload["live_items"] == []
        assert payload["scanner_started"] is False
        assert payload["live_ws"]["connection_state"] == "Disconnected"

    asyncio.run(scenario())


def test_handle_ws_message_supports_get_spread_chart():
    async def scenario():
        _reset_main_state()
        main.spread_chart_service = _FakeSpreadChartService()

        ws = _FakeWs()
        await main.handle_ws_message(
            ws,
            json.dumps(
                {
                    "type": "get_spread_chart",
                    "data": {
                        "canonical_symbol": "BTCUSDT",
                        "resolution": "5m",
                        "range": "1d",
                    },
                }
            ),
        )

        chart_response = next(payload for payload in ws.responses if payload["type"] == "spread_chart_response")
        assert chart_response["data"]["canonical_symbol"] == "BTCUSDT"
        assert chart_response["data"]["resolution"] == "5m"
        assert chart_response["data"]["range"] == "1d"
        assert "prices" in chart_response["data"]["series"]
        assert "spread" in chart_response["data"]["series"]
        assert "std_bands" in chart_response["data"]["series"]["spread"]

    asyncio.run(scenario())


def test_handle_ws_message_supports_spread_execution_commands():
    async def scenario():
        _reset_main_state()
        main.spread_execution_service = _FakeSpreadExecutionService()

        ws = _FakeWs()
        await main.handle_ws_message(
            ws,
            json.dumps(
                {
                    "type": "open_spread_position",
                    "data": {
                        "canonical_symbol": "BTCUSDT",
                        "direction": "BUY_SPREAD",
                        "legs": {
                            "long_exchange": "binance",
                            "short_exchange": "bybit",
                        },
                    },
                }
            ),
        )
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "get_active_spread_positions", "data": {}}),
        )
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "close_spread_position", "data": {"position_id": "spread-pos-1"}}),
        )
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "recover_spread_position", "data": {"position_id": "spread-pos-1"}}),
        )
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "get_spread_position_history", "data": {"limit": 10}}),
        )

        response_types = [payload["type"] for payload in ws.responses]
        opened_payload = next(payload for payload in ws.responses if payload["type"] == "spread_position_opened")
        active_payload = next(payload for payload in ws.responses if payload["type"] == "active_spread_positions")
        closed_payload = next(payload for payload in ws.responses if payload["type"] == "spread_position_closed")
        recovered_payload = next(payload for payload in ws.responses if payload["type"] == "spread_position_recovered")
        history_payload = next(payload for payload in ws.responses if payload["type"] == "spread_position_history")

        assert "spread_position_opened" in response_types
        assert "active_spread_positions" in response_types
        assert "spread_position_closed" in response_types
        assert "spread_position_recovered" in response_types
        assert "spread_position_history" in response_types
        assert opened_payload["data"]["status"] == "OPEN"
        assert active_payload["data"]["items"][0]["id"] == "spread-pos-1"
        assert closed_payload["data"]["status"] == "CLOSE_FAILED"
        assert recovered_payload["data"]["status"] == "CLOSED"
        assert history_payload["data"]["items"][0]["net_pnl"] == 8.0

    asyncio.run(scenario())


def test_broadcast_spread_execution_updates_publishes_active_position(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.spread_execution_service = _FakeSpreadExecutionService()
        await main.spread_execution_service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "legs": {},
        })

        published = []

        async def _fake_broadcast(msg_type: str, data: dict):
            published.append((msg_type, data))

        monkeypatch.setattr(main, "ws_broadcast", _fake_broadcast)

        await main.broadcast_spread_execution_updates_once()

        assert len(published) == 1
        assert published[0][0] == "spread_position_update"
        assert published[0][1]["id"] == "spread-pos-1"
        assert published[0][1]["status"] == "OPEN"

    asyncio.run(scenario())


def test_handle_ws_message_ignores_reply_when_ws_is_closing(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.spread_chart_service = _FakeSpreadChartService()

        class _ClosingWs(_FakeWs):
            async def send_json(self, payload: dict):
                raise ConnectionResetError("Cannot write to closing transport")

        ws = _ClosingWs()
        await main.handle_ws_message(
            ws,
            json.dumps(
                {
                    "type": "get_spread_chart",
                    "data": {
                        "canonical_symbol": "BTCUSDT",
                        "resolution": "5m",
                        "range": "1d",
                    },
                }
            ),
        )

    asyncio.run(scenario())


def test_spread_ws_connection_stays_selected_symbol_only():
    async def scenario():
        _reset_main_state()
        main.spread_live_bridge = _FakeSpreadLiveBridge()

        ws = _FakeWs()
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "connect_spread_ws", "data": {"canonical_symbol": "ETHUSDT"}}),
        )
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "connect_spread_ws", "data": {"canonical_symbol": "BTCUSDT"}}),
        )

        connected_payloads = [payload for payload in ws.responses if payload["type"] == "spread_ws_connected"]

        assert len(connected_payloads) == 2
        assert connected_payloads[-1]["data"]["canonical_symbol"] == "BTCUSDT"
        assert main.spread_live_bridge.connected_symbol == "BTCUSDT"

    asyncio.run(scenario())


def test_main_ws_layer_still_uses_existing_spread_message_names():
    router = main.get_ws_router()

    assert router.can_handle("connect_spread_ws") is True
    assert router.can_handle("disconnect_spread_ws") is True
    assert router.can_handle("get_spread_chart") is True
    assert router.can_handle("open_spread_position") is True
    assert router.can_handle("close_spread_position") is True
    assert router.can_handle("recover_spread_position") is True
    assert router.can_handle("get_active_spread_positions") is True
    assert router.can_handle("get_spread_position_history") is True
