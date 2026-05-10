import asyncio
import json
from pathlib import Path

import main


class _FakeWs:
    def __init__(self):
        self.responses = []

    async def send_json(self, payload: dict):
        self.responses.append(payload)


class _FakeDb:
    def __init__(self):
        self.settings = {
            "telegram_bot_token": "token-123",
            "telegram_chat_id": "chat-456",
            "telegram_alert_minutes": "30, 5",
        }
        self.set_calls = []

    async def get_setting(self, key: str, default: str = "") -> str:
        return self.settings.get(key, default)

    async def set_setting(self, key: str, value: str):
        self.settings[key] = value
        self.set_calls.append((key, value))


class _FakeNotifier:
    def __init__(self):
        self.is_enabled = False
        self.configure_calls = []

    def configure(self, bot_token: str, chat_id: str):
        self.configure_calls.append((bot_token, chat_id))
        self.is_enabled = bool(bot_token and chat_id)

    async def test_connection(self):
        return True


ROOT = Path(__file__).resolve().parent.parent


def test_get_settings_redacts_telegram_secrets(monkeypatch):
    async def scenario():
        monkeypatch.setattr(main, "db", _FakeDb())
        monkeypatch.setattr(main, "notifier", _FakeNotifier())

        ws = _FakeWs()
        await main.handle_ws_message(
            ws,
            json.dumps({"type": "get_settings", "data": {}}),
        )

        assert len(ws.responses) == 1
        payload = ws.responses[0]
        assert payload["type"] == "settings"
        assert "telegram_bot_token" not in payload["data"]
        assert "telegram_chat_id" not in payload["data"]
        assert payload["data"]["telegram_configured"] is True
        assert payload["data"]["telegram_alert_minutes"] == "30, 5"

    asyncio.run(scenario())


def test_save_telegram_keeps_existing_credentials_when_fields_are_blank(monkeypatch):
    async def scenario():
        fake_db = _FakeDb()
        fake_notifier = _FakeNotifier()
        monkeypatch.setattr(main, "db", fake_db)
        monkeypatch.setattr(main, "notifier", fake_notifier)

        ws = _FakeWs()
        await main.handle_ws_message(
            ws,
            json.dumps({
                "type": "save_telegram",
                "data": {
                    "bot_token": "",
                    "chat_id": "",
                    "alert_minutes": "15, 3",
                },
            }),
        )

        assert fake_db.settings["telegram_bot_token"] == "token-123"
        assert fake_db.settings["telegram_chat_id"] == "chat-456"
        assert fake_db.settings["telegram_alert_minutes"] == "15, 3"
        assert fake_notifier.configure_calls == [("token-123", "chat-456")]
        assert ws.responses[-1]["type"] == "telegram_saved"
        assert ws.responses[-1]["data"]["enabled"] is True

    asyncio.run(scenario())


def test_main_ws_layer_still_uses_existing_settings_message_names():
    router = main.get_ws_router()

    assert router.can_handle("get_settings") is True
    assert router.can_handle("save_telegram") is True
