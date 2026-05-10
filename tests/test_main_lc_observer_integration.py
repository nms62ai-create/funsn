import asyncio

import main


class _FakeVault:
    def __init__(self, path):
        self.path = path


class _FakeDb:
    def __init__(self, path, vault):
        self.path = path
        self.vault = vault
        self.settings = {}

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


class _FakeExchange:
    def __init__(self, name: str):
        self.name = name
        self.connected = False

    async def connect(self):
        self.connected = True

    async def disconnect(self):
        self.connected = False

    def set_credentials(self, *_args):
        return None

    def get_status(self):
        return {"exchange": self.name, "connected": self.connected}


class _FakeFundingMonitor:
    def __init__(self, exchanges):
        self.exchanges = exchanges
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

    def get_exchanges_status(self):
        return []

    def get_latest_rate(self, exchange: str, symbol: str):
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
        self.entry_lookup = callback

    def get_active_tasks(self):
        return []

    async def stop_all(self):
        return None


class _FakeNotifier:
    def __init__(self, *_args):
        self.is_enabled = False
        self.commands = {}

    def on_command(self, command, handler):
        self.commands[command] = handler

    async def start(self):
        return None

    async def stop(self):
        return None


class _FakeObservationService:
    def __init__(self, db, exchanges):
        self.db = db
        self.exchanges = exchanges
        self.stop_called = False

    async def handle_funding_rates(self, rates):
        return None

    async def stop(self):
        self.stop_called = True


def _reset_main_state():
    main.vault = None
    main.db = None
    main.auth = None
    main.funding_monitor = None
    main.task_manager = None
    main.notifier = None
    main.exchanges = {}
    main.ws_clients = set()
    main.lc_observer_service = None


def test_main_wires_lc_observer_service_into_funding_monitor(monkeypatch):
    async def scenario():
        _reset_main_state()
        monkeypatch.setattr(main, "KeyVault", _FakeVault)
        monkeypatch.setattr(main, "Database", _FakeDb)
        monkeypatch.setattr(main, "AuthManager", _FakeAuthManager)
        monkeypatch.setattr(main, "BinanceAdapter", lambda: _FakeExchange("binance"))
        monkeypatch.setattr(main, "BybitAdapter", lambda: _FakeExchange("bybit"), raising=False)
        monkeypatch.setattr(main, "FundingMonitor", _FakeFundingMonitor)
        monkeypatch.setattr(main, "TaskManager", _FakeTaskManager)
        monkeypatch.setattr(main, "TelegramNotifier", _FakeNotifier)
        monkeypatch.setattr(main, "FundingObservationService", _FakeObservationService, raising=False)

        await main.on_startup(object())

        assert main.lc_observer_service is not None
        assert len(main.funding_monitor._callbacks) == 2
        assert any(
            getattr(cb, "__self__", None) is main.lc_observer_service
            for cb in main.funding_monitor._callbacks
        )

        await main.on_shutdown(object())

        assert main.lc_observer_service.stop_called is True

    asyncio.run(scenario())
