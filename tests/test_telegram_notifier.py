import asyncio

from notifier.telegram import TelegramNotifier
from storage.models import TradeRecord


def test_test_connection_returns_false_without_credentials():
    async def scenario():
        notifier = TelegramNotifier()
        assert await notifier.test_connection() is False

    asyncio.run(scenario())


def test_test_connection_returns_underlying_send_result(monkeypatch):
    async def scenario():
        notifier = TelegramNotifier("token", "chat")

        async def fake_send(_text: str, parse_mode: str = "HTML"):
            return parse_mode == "HTML"

        monkeypatch.setattr(notifier, "_send_message", fake_send)
        assert await notifier.test_connection() is True

    asyncio.run(scenario())


def test_send_trade_result_marks_unfilled_no_trade(monkeypatch):
    async def scenario():
        notifier = TelegramNotifier("token", "chat")
        sent_messages = []

        async def fake_send(text: str, parse_mode: str = "HTML"):
            sent_messages.append((text, parse_mode))
            return True

        monkeypatch.setattr(notifier, "_send_message", fake_send)

        await notifier.send_trade_result(
            TradeRecord(
                exchange="bybit",
                symbol="AXLUSDT",
                quantity=838.0,
                funding_rate=0.015,
                strategy="A",
                leverage=10,
                status="NO_TRADE",
                note="Limit not filled",
            )
        )

        assert sent_messages
        text, parse_mode = sent_messages[0]
        assert parse_mode == "HTML"
        assert "НЕ ИСПОЛНЕНО" in text
        assert "НЕТ СДЕЛКИ (ТАЙМИНГ)" not in text

    asyncio.run(scenario())


def test_send_trade_result_marks_timing_no_trade(monkeypatch):
    async def scenario():
        notifier = TelegramNotifier("token", "chat")
        sent_messages = []

        async def fake_send(text: str, parse_mode: str = "HTML"):
            sent_messages.append((text, parse_mode))
            return True

        monkeypatch.setattr(notifier, "_send_message", fake_send)

        await notifier.send_trade_result(
            TradeRecord(
                exchange="bybit",
                symbol="RAVEUSDT",
                quantity=3.0,
                funding_rate=0.02,
                strategy="A",
                leverage=10,
                status="NO_TRADE",
                note="Clock quality gate: clock_uncertainty_ms=67",
            )
        )

        assert sent_messages
        text, parse_mode = sent_messages[0]
        assert parse_mode == "HTML"
        assert "НЕТ СДЕЛКИ (ТАЙМИНГ)" in text
        assert "НЕ ИСПОЛНЕНО" not in text

    asyncio.run(scenario())


def test_send_trade_result_marks_connectivity_no_trade(monkeypatch):
    async def scenario():
        notifier = TelegramNotifier("token", "chat")
        sent_messages = []

        async def fake_send(text: str, parse_mode: str = "HTML"):
            sent_messages.append((text, parse_mode))
            return True

        monkeypatch.setattr(notifier, "_send_message", fake_send)

        await notifier.send_trade_result(
            TradeRecord(
                exchange="binance",
                symbol="BSBUSDT",
                quantity=36.0,
                funding_rate=0.01,
                strategy="L1",
                leverage=10,
                status="NO_TRADE",
                note="Connectivity gate: trading_channel=True market_ws=False depth_ws=False local_orderbook=False",
            )
        )

        assert sent_messages
        text, parse_mode = sent_messages[0]
        assert parse_mode == "HTML"
        assert "ПЛОХОЙ КОННЕКТ - НЕТ СДЕЛКИ" in text
        assert "НЕ ИСПОЛНЕНО" not in text
        assert "Причина: не готовы market/depth каналы" in text

    asyncio.run(scenario())
