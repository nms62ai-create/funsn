import asyncio
import json
from datetime import datetime, timezone

import main


class _FakeVault:
    def __init__(self, path):
        self.path = path


class _FakeDb:
    def __init__(self, path, vault):
        self.path = path
        self.vault = vault
        self.connected = False
        self.settings = {}
        self.api_keys = {}

    async def connect(self):
        self.connected = True

    async def close(self):
        self.connected = False

    async def get_api_keys(self, exchange: str):
        if exchange in self.api_keys:
            return self.api_keys[exchange]
        if exchange == "binance":
            return {"public_key": "bin-pub", "secret_key": "bin-sec"}
        if exchange == "bybit":
            return {"public_key": "byb-pub", "secret_key": "byb-sec"}
        return None

    async def save_api_keys(self, exchange: str, public_key: str, secret_key: str):
        self.api_keys[exchange] = {
            "public_key": public_key,
            "secret_key": secret_key,
        }

    async def get_all_exchanges_status(self):
        return [
            {"exchange": "binance", "is_active": True, "created_at": "2026-01-01"},
            {"exchange": "bybit", "is_active": True, "created_at": "2026-01-01"},
        ]

    async def get_setting(self, key: str, default: str = "") -> str:
        return self.settings.get(key, default)


class _FakeAuthManager:
    def __init__(self, db):
        self.db = db
        self.default_user_ensured = False

    async def ensure_default_user(self):
        self.default_user_ensured = True


class _BaseFakeExchange:
    def __init__(self, name: str):
        self.name = name
        self.connected = False
        self.credentials = None

    async def connect(self):
        self.connected = True

    async def disconnect(self):
        self.connected = False

    def set_credentials(self, api_key: str, api_secret: str):
        self.credentials = (api_key, api_secret)

    @property
    def has_credentials(self):
        return bool(self.credentials and all(self.credentials))

    def get_status(self):
        return {
            "exchange": self.name,
            "connected": self.connected,
            "has_credentials": self.has_credentials,
        }


class _FakeBinanceAdapter(_BaseFakeExchange):
    def __init__(self):
        super().__init__("binance")


class _FakeBybitAdapter(_BaseFakeExchange):
    def __init__(self):
        super().__init__("bybit")


class _TrackingBybitAdapter(_FakeBybitAdapter):
    def __init__(self):
        super().__init__()
        self.set_credentials_calls = []

    def set_credentials(self, api_key: str, api_secret: str):
        self.set_credentials_calls.append((api_key, api_secret))
        super().set_credentials(api_key, api_secret)


class _FakeFundingMonitor:
    def __init__(self, exchanges):
        self.exchanges = exchanges
        self.started = False
        self._callbacks = []

    def subscribe(self, callback):
        self._callbacks.append(callback)

    async def start(self):
        self.started = True

    async def stop(self):
        self.started = False

    def get_current_rates(self):
        return []

    def get_exchanges_status(self):
        return [exchange.get_status() for exchange in self.exchanges.values()]


class _FakeTaskManager:
    def __init__(self, exchanges, db):
        self.exchanges = exchanges
        self.db = db

    def set_log_callback(self, callback):
        self.log_callback = callback

    def set_status_callback(self, callback):
        self.status_callback = callback

    def get_active_tasks(self):
        return []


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

    async def send_startup(self):
        return None


class _FakeWs:
    def __init__(self):
        self.responses = []

    async def send_json(self, payload: dict):
        self.responses.append(payload)


class _FakeCreateTaskManager:
    def __init__(self):
        self.create_calls = []
        self.added_tasks = []

    async def create_task(self, **kwargs):
        self.create_calls.append(kwargs)
        return {
            "id": "task-1",
            "exchange": kwargs["exchange"],
            "symbol": kwargs["symbol"],
            "state": "IDLE",
        }

    async def add_task(self, task):
        self.added_tasks.append(task)
        return True


class _FakeTelegramNotifier:
    def __init__(self):
        self.is_enabled = True
        self.messages = []

    async def _send_message(self, text: str, parse_mode: str = "HTML"):
        self.messages.append(text)
        return True


class _FakeBybitTradingExchange(_FakeBybitAdapter):
    async def get_mark_price(self, symbol: str):
        return 100.0

    async def get_exchange_info(self, symbol: str):
        return {
            "tick_size": 0.1,
            "step_size": 0.01,
            "quantity_precision": 2,
        }


class _FakeBinanceTradingExchange(_FakeBinanceAdapter):
    async def get_mark_price(self, symbol: str):
        return 100.0

    async def get_exchange_info(self, symbol: str):
        return {
            "tick_size": 0.1,
            "step_size": 0.01,
            "quantity_precision": 2,
        }


def _reset_main_state():
    main.vault = None
    main.db = None
    main.auth = None
    main.funding_monitor = None
    main.task_manager = None
    main.notifier = None
    main.exchanges = {}
    main.ws_clients = set()


def test_on_startup_registers_bybit(monkeypatch):
    async def scenario():
        _reset_main_state()
        monkeypatch.setattr(main, "KeyVault", _FakeVault)
        monkeypatch.setattr(main, "Database", _FakeDb)
        monkeypatch.setattr(main, "AuthManager", _FakeAuthManager)
        monkeypatch.setattr(main, "BinanceAdapter", _FakeBinanceAdapter)
        monkeypatch.setattr(main, "BybitAdapter", _FakeBybitAdapter, raising=False)
        monkeypatch.setattr(main, "FundingMonitor", _FakeFundingMonitor)
        monkeypatch.setattr(main, "TaskManager", _FakeTaskManager)
        monkeypatch.setattr(main, "TelegramNotifier", _FakeNotifier)

        await main.on_startup(object())

        assert "binance" in main.exchanges
        assert "bybit" in main.exchanges
        assert main.exchanges["binance"].credentials == ("bin-pub", "bin-sec")
        assert main.exchanges["bybit"].credentials == ("byb-pub", "byb-sec")
        assert main.funding_monitor.started is True
        assert "/help" in main.notifier.commands
        assert "/stat" in main.notifier.commands
        assert "/taskw" in main.notifier.commands

    asyncio.run(scenario())


def test_telegram_help_lists_available_commands(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.notifier = _FakeTelegramNotifier()

        await main.on_tg_help_command("chat-1", "/help")

        assert main.notifier.messages == [
            "ℹ️ <b>Доступные команды:</b>\n"
            "/status — текущие фандинги\n"
            "/tasks — активные задачи\n"
            "/task — создать задачу\n"
            "/task l1 — шаблон L1\n"
            "/taskw [coin] [time] [$] [funding_%] [lev] — Bybit W\n"
            "/stat [EX] [SYM] — статистика монеты\n"
            "/cancel [ID] — отменить задачу\n"
            "/stop — отменить все задачи\n"
            "/help — список команд"
        ]

    asyncio.run(scenario())


def test_telegram_stat_returns_symbol_trade_count_and_net_pnl(monkeypatch):
    class _StatsDb:
        async def get_trades(self, limit: int = 100, offset: int = 0):
            assert limit == 500
            if offset > 0:
                return []
            return [
                {
                    "exchange": "binance",
                    "symbol": "BSBUSDT",
                    "pnl": 10.0,
                    "fee": -1.0,
                    "funding_paid": 0.5,
                },
                {
                    "exchange": "BINANCE",
                    "symbol": "bsbusdt",
                    "pnl": -2.0,
                    "fee": -0.2,
                    "funding_paid": None,
                },
                {
                    "exchange": "binance",
                    "symbol": "BSBUSDT",
                    "pnl": 5.0,
                    "fee": -0.1,
                    "funding_paid": 0.14567,
                },
                {
                    "exchange": "bybit",
                    "symbol": "BSBUSDT",
                    "pnl": 100.0,
                    "fee": 0.0,
                    "funding_paid": 0.0,
                },
            ]

    async def scenario():
        _reset_main_state()
        main.db = _StatsDb()
        main.notifier = _FakeTelegramNotifier()

        await main.on_tg_stat_command("chat-1", "/stat binance bsbusdt")

        assert main.notifier.messages == [
            "📊 <b>Статистика binance:BSBUSDT</b>\n"
            "Сделок: <b>3</b>\n"
            "Чистый PnL: <b>+12.3457 USDT</b>"
        ]

    asyncio.run(scenario())


def test_telegram_stat_uses_database_aggregate_query(monkeypatch):
    class _Cursor:
        async def fetchone(self):
            return {"trade_count": 2, "net_pnl": 7.3}

    class _SqlDb:
        def __init__(self):
            self.calls = []

        async def execute(self, sql: str, params: tuple):
            self.calls.append((sql, params))
            return _Cursor()

    class _StatsDb:
        def __init__(self):
            self._db = _SqlDb()

        async def get_trades(self, limit: int = 100, offset: int = 0):
            raise AssertionError("stat should use SQL aggregate query")

    async def scenario():
        _reset_main_state()
        main.db = _StatsDb()
        main.notifier = _FakeTelegramNotifier()

        await main.on_tg_stat_command("chat-1", "/stat binance BSBUSDT")

        assert len(main.db._db.calls) == 1
        assert main.db._db.calls[0][1] == ("binance", "BSBUSDT")
        assert main.notifier.messages == [
            "📊 <b>Статистика binance:BSBUSDT</b>\n"
            "Сделок: <b>2</b>\n"
            "Чистый PnL: <b>+7.3000 USDT</b>"
        ]

    asyncio.run(scenario())


def test_telegram_stat_requires_exchange_and_symbol(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.db = object()
        main.notifier = _FakeTelegramNotifier()

        await main.on_tg_stat_command("chat-1", "/stat binance")

        assert main.notifier.messages == [
            "⚠️ Укажите биржу и символ: <code>/stat [биржа] [символ]</code>"
        ]

    asyncio.run(scenario())


def test_get_exchanges_status_includes_bybit(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.funding_monitor = _FakeFundingMonitor({
            "binance": _FakeBinanceAdapter(),
            "bybit": _FakeBybitAdapter(),
        })
        await main.funding_monitor.start()
        main.db = _FakeDb(None, None)

        ws = _FakeWs()
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "get_exchanges_status", "data": {}}),
        )

        assert len(ws.responses) == 1
        payload = ws.responses[0]
        assert payload["type"] == "exchanges_status"
        exchanges = {item["exchange"] for item in payload["data"]["connections"]}
        assert "binance" in exchanges
        assert "bybit" in exchanges

    asyncio.run(scenario())


def test_save_api_keys_updates_bybit_adapter_credentials(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.db = _FakeDb(None, None)
        main.exchanges = {"bybit": _TrackingBybitAdapter()}

        ws = _FakeWs()
        await main.handle_ws_message(
            ws,
            json.dumps({
                "type": "save_api_keys",
                "data": {
                    "exchange": "bybit",
                    "public_key": "pub",
                    "secret_key": "sec",
                },
            }),
        )

        assert ws.responses[-1]["type"] == "api_keys_saved"
        assert main.exchanges["bybit"].set_credentials_calls == [("pub", "sec")]

    asyncio.run(scenario())


def test_create_task_accepts_bybit_with_loaded_keys(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()

        ws = _FakeWs()
        await main.handle_ws_message(
            ws,
            json.dumps({
                "type": "create_task",
                "data": {
                    "exchange": "bybit",
                    "symbol": "BTCUSDT",
                    "t0_time": "23:59:59",
                    "quantity": 0.25,
                    "quantity_mode": "usdt",
                    "funding_rate": 0.004,
                    "ff_pct": 0.008,
                    "strategy": "A",
                    "leverage": 5,
                },
            }),
        )

        assert ws.responses[-1]["type"] == "task_created"
        assert main.task_manager.create_calls[-1]["exchange"] == "bybit"
        assert main.task_manager.create_calls[-1]["symbol"] == "BTCUSDT"
        assert main.task_manager.create_calls[-1]["quantity_mode"] == "usdt"
        assert main.task_manager.create_calls[-1]["ff_pct"] == 0.008

    asyncio.run(scenario())


def test_create_task_applies_l1_defaults(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()

        ws = _FakeWs()
        await main.handle_ws_message(
            ws,
            json.dumps({
                "type": "create_task",
                "data": {
                    "exchange": "binance",
                    "symbol": "BTCUSDT",
                    "t0_time": "23:59:59",
                    "quantity": 100.0,
                    "quantity_mode": "usdt",
                    "funding_rate": 0.008,
                    "strategy": "L1",
                    "leverage": 10,
                    "lc_blackout_s": 9.0,
                    "lc_zone_width_pct": 0.1,
                    "lc_test_mode": True,
                    "lc_test_drop_multiple": 1.4,
                },
            }),
        )

        assert ws.responses[-1]["type"] == "task_created"
        kwargs = main.task_manager.create_calls[-1]
        assert kwargs["strategy"] == "L1"
        assert kwargs["lc_ladder_count"] == 3
        assert kwargs["lc_ladder_weights"] == [0.2, 0.3, 0.5]
        assert kwargs["lc_placement_offset_ms"] == 100
        assert kwargs["lc_stop_loss_pct"] == 0.01
        assert kwargs["lc_take_profit_factor"] == 0.8
        assert kwargs["lc_profit_activation"] == 0.0
        assert kwargs["lc_profit_lock"] == 0.0
        assert kwargs["lc_zone_width_pct"] == 0.8
        assert kwargs["lc_blackout_s"] == 1.0
        assert kwargs["lc_test_mode"] is True
        assert kwargs["lc_test_drop_multiple"] == 1.4
        assert kwargs["lc_history_source"] == "all"
        assert kwargs["lc_management_timeout_s"] == 3.0

    asyncio.run(scenario())


def test_telegram_task_uses_bybit_mark_price_and_step_size(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()
        main.notifier = _FakeTelegramNotifier()
        main.exchanges = {"bybit": _FakeBybitTradingExchange()}

        await main.on_tg_task_command(
            "chat-1",
            "/task bybit BTCUSDT 23:59 100 0.4 D 10 0.8",
        )

        assert len(main.task_manager.added_tasks) == 1
        task = main.task_manager.added_tasks[0]
        assert task.exchange == "bybit"
        assert task.symbol == "BTCUSDT"
        assert task.quantity == 1.0
        assert task.notional_usdt == 100.0
        assert task.funding_rate == 0.004
        assert task.ff_pct == 0.008
        assert task.leverage == 10
        assert task.t0_time.tzinfo is not None
        assert task.t0_time.hour == 23
        assert task.t0_time.minute == 59
        assert any("Задача создана" in msg for msg in main.notifier.messages)

    asyncio.run(scenario())


def test_telegram_task_creates_l1_with_fixed_defaults(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()
        main.notifier = _FakeTelegramNotifier()
        main.exchanges = {"binance": _FakeBinanceTradingExchange()}

        await main.on_tg_task_command(
            "chat-1",
            "/task binance BTCUSDT 23:59 100 0.8 L1 10",
        )

        assert len(main.task_manager.added_tasks) == 1
        task = main.task_manager.added_tasks[0]
        assert task.exchange == "binance"
        assert task.symbol == "BTCUSDT"
        assert task.quantity == 1.0
        assert task.notional_usdt == 100.0
        assert task.funding_rate == 0.008
        assert task.strategy == main.EntryStrategy.LIQUIDITY_CATCH_SIMPLE
        assert task.leverage == 10
        assert task.ff_pct == 0.0
        assert task.lc_ladder_count == 3
        assert task.lc_ladder_weights == [0.2, 0.3, 0.5]
        assert task.lc_placement_offset_ms == 100
        assert task.lc_stop_loss_pct == 0.01
        assert task.lc_take_profit_factor == 0.8
        assert task.lc_profit_activation == 0.0
        assert task.lc_profit_lock == 0.0
        assert task.lc_zone_width_pct == 0.8
        assert task.lc_blackout_s == 1.0
        assert task.lc_history_source == "all"
        assert task.lc_heatmap_threshold == 8.0
        assert task.lc_management_timeout_s == 3.0
        assert task.lc_test_mode is False
        assert task.lc_test_drop_multiple == 1.0
        message = main.notifier.messages[-1]
        assert "💎 BTCUSDT |" in message
        assert "\nBinance стратегия L1\n" in message
        assert "🎯 Funding: 0.8% | Плечо: 10x" in message
        assert "FF:" not in message
        assert "Цель:" not in message

    asyncio.run(scenario())


def test_telegram_task_l1_returns_template(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()
        main.notifier = _FakeTelegramNotifier()

        await main.on_tg_task_command("chat-1", "/task l1")

        assert main.task_manager.added_tasks == []
        assert main.notifier.messages == [
            "📝 <b>Создание задачи L1:</b>\n\n"
            "Формат:\n<code>/task binance [символ] [время] [бюджет_$] [funding_%] L1 [плечо]</code>\n\n"
            "Пример:\n<code>/task binance BSBUSDT 23:59 100 0.8 L1 10</code>"
        ]

    asyncio.run(scenario())


def test_telegram_l1_rejects_non_binance_exchange(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()
        main.notifier = _FakeTelegramNotifier()
        main.exchanges = {"bybit": _FakeBybitTradingExchange()}

        await main.on_tg_task_command(
            "chat-1",
            "/task bybit BTCUSDT 23:59 100 0.8 L1 10",
        )

        assert main.task_manager.added_tasks == []
        assert any("Binance" in msg for msg in main.notifier.messages)

    asyncio.run(scenario())


def test_telegram_l1_rejects_extra_ff_argument(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()
        main.notifier = _FakeTelegramNotifier()
        main.exchanges = {"binance": _FakeBinanceTradingExchange()}

        await main.on_tg_task_command(
            "chat-1",
            "/task binance BTCUSDT 23:59 100 0.8 L1 10 0.5",
        )

        assert main.task_manager.added_tasks == []
        assert any("Создание задачи L1" in msg for msg in main.notifier.messages)

    asyncio.run(scenario())


def test_telegram_taskw_creates_bybit_wall_task_with_fixed_defaults(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()
        main.notifier = _FakeTelegramNotifier()
        main.exchanges = {"bybit": _FakeBybitTradingExchange()}

        await main.on_tg_taskw_command(
            "chat-1",
            "/taskw LABUSDT 23:59:59 100 1.2 7",
        )

        assert len(main.task_manager.added_tasks) == 1
        task = main.task_manager.added_tasks[0]
        assert task.exchange == "bybit"
        assert task.symbol == "LABUSDT"
        assert task.quantity == 1.0
        assert task.notional_usdt == 100.0
        assert task.funding_rate == 0.012
        assert task.strategy == main.EntryStrategy.BYBIT_WALL_LONG
        assert task.leverage == 7
        assert task.ff_pct == 0.0
        assert task.wall_entry_window_ms == 250
        assert task.wall_min_bid_multiplier == 2.0
        assert task.wall_danger_window_seconds == 2.0
        assert task.wall_position_timeout_seconds == 10.0
        assert task.wall_sdk_mode == "log_only"
        assert task.wall_baseline_seconds == 20.0
        assert task.t0_time.hour == 23
        assert task.t0_time.minute == 59
        assert task.t0_time.second == 59
        assert "LABUSDT" in main.notifier.messages[-1]
        assert "W" in main.notifier.messages[-1]

    asyncio.run(scenario())


def test_telegram_taskw_returns_format_hint_for_bad_args(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()
        main.notifier = _FakeTelegramNotifier()
        main.exchanges = {"bybit": _FakeBybitTradingExchange()}

        await main.on_tg_taskw_command("chat-1", "/taskw LABUSDT")

        assert main.task_manager.added_tasks == []
        assert "taskw" in main.notifier.messages[-1]
        assert "[coin]" in main.notifier.messages[-1]

    asyncio.run(scenario())
