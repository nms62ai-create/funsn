"""Telegram notification module.

Sends trade results and alerts to a Telegram chat via Bot API.
Uses aiohttp for async HTTP requests.
"""

import asyncio
import logging
from typing import Optional

import aiohttp

from storage.models import TradeRecord

logger = logging.getLogger(__name__)

TELEGRAM_API = "https://api.telegram.org/bot{token}/sendMessage"


class TelegramNotifier:
    """Sends notifications to Telegram chat."""

    def __init__(self, bot_token: str = "", chat_id: str = ""):
        self._bot_token = bot_token
        self._chat_id = chat_id
        self._session: Optional[aiohttp.ClientSession] = None
        self._enabled = bool(bot_token and chat_id)
        self._polling_task: Optional[asyncio.Task] = None
        self._command_handlers = {}

    @property
    def is_enabled(self) -> bool:
        return self._enabled

    def on_command(self, command: str, handler):
        """Register a command handler."""
        self._command_handlers[command] = handler

    def configure(self, bot_token: str, chat_id: str):
        """Update Telegram credentials."""
        self._bot_token = bot_token
        self._chat_id = chat_id
        self._enabled = bool(bot_token and chat_id)

    async def start(self):
        """Initialize HTTP session and start polling."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        
        if self._enabled and not self._polling_task:
            self._polling_task = asyncio.create_task(self._poll_updates())

    async def stop(self):
        """Close HTTP session and stop polling."""
        if self._polling_task:
            self._polling_task.cancel()
            self._polling_task = None
            
        if self._session and not self._session.closed:
            await self._session.close()

    async def _poll_updates(self):
        """Long polling loop for Telegram updates."""
        offset = 0
        get_updates_url = f"https://api.telegram.org/bot{self._bot_token}/getUpdates"
        
        while self._enabled:
            if self._session is None or self._session.closed:
                self._session = aiohttp.ClientSession()
                
            try:
                params = {"offset": offset, "timeout": 30}
                async with self._session.get(get_updates_url, params=params, timeout=35) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        for result in data.get("result", []):
                            update_id = result["update_id"]
                            offset = update_id + 1
                            message = result.get("message", {})
                            text = message.get("text", "")
                            chat_id = str(message.get("chat", {}).get("id", ""))
                            
                            # Accept commands only from registered chat
                            if chat_id == self._chat_id and text.startswith("/"):
                                command = text.split(" ")[0].split("@")[0].strip()
                                handler = self._command_handlers.get(command)
                                if handler:
                                    try:
                                        await handler(chat_id, text)
                                    except Exception as e:
                                        logger.error(f"Telegram command {command} error: {e}")
            except asyncio.CancelledError:
                break
            except Exception as e:
                if not isinstance(e, asyncio.TimeoutError):
                    logger.debug(f"Telegram polling error: {e}")
                await asyncio.sleep(2)

    async def _send_message(self, text: str, parse_mode: str = "HTML") -> bool:
        """Send a message to the configured Telegram chat."""
        if not self._enabled:
            return False

        if self._session is None or self._session.closed:
            await self.start()

        url = TELEGRAM_API.format(token=self._bot_token)
        payload = {
            "chat_id": self._chat_id,
            "text": text,
            "parse_mode": parse_mode,
        }

        try:
            async with self._session.post(url, json=payload) as resp:
                if resp.status != 200:
                    body = await resp.text()
                    logger.error(f"Telegram send error: {resp.status} {body}")
                    return False
                else:
                    logger.debug("Telegram message sent")
                    return True
        except Exception as e:
            logger.error(f"Telegram send error: {e}")
            return False

    async def send_trade_result(self, record: TradeRecord):
        """Send a formatted trade result notification."""
        status_emoji = {
            "SUCCESS": "🎯",
            "FAILED": "❌",
            "PARTIAL": "⚠️",
            "NO_TRADE": "⏸️",
        }
        emoji = status_emoji.get(record.status, "ℹ️")

        status_text = {
            "SUCCESS": "УСПЕХ",
            "FAILED": "НЕУДАЧА",
            "PARTIAL": "ИСПОЛНЕН — НЕ ДОХОД",
            "NO_TRADE": "БЕЗ СДЕЛКИ",
        }

        note = (record.note or "").strip()
        if record.status == "NO_TRADE":
            if note.startswith("Clock quality gate:"):
                status_text["NO_TRADE"] = "НЕТ СДЕЛКИ (ТАЙМИНГ)"
            elif note.startswith("Connectivity gate:"):
                status_text["NO_TRADE"] = "ПЛОХОЙ КОННЕКТ - НЕТ СДЕЛКИ"
            else:
                status_text["NO_TRADE"] = "НЕ ИСПОЛНЕНО"

        lines = [
            f"{emoji} <b>{status_text.get(record.status, record.status)}</b>",
            f"",
            f"📊 <b>#{record.symbol}</b> @ #{record.exchange.upper()}",
        ]

        if record.status == "NO_TRADE":
            if note.startswith("Clock quality gate:"):
                lines.append("Причина: тайминг")
            elif note.startswith("Connectivity gate:"):
                lines.append("Причина: не готовы market/depth каналы")
            elif note == "Limit not filled":
                lines.append("Причина: ордер не исполнен")

        if record.entry_price:
            lines.append(f"Вход: <code>{record.entry_price}</code>")
        if record.close_price:
            lines.append(f"Закрытие: <code>{record.close_price}</code>")
        has_fin_data = any(x is not None for x in [record.pnl, record.fee, record.funding_paid])
        if has_fin_data:
            r_pnl = record.pnl or 0.0
            r_fee = record.fee or 0.0
            r_fund = record.funding_paid or 0.0
            net_pnl = r_pnl + r_fee + r_fund
            net_sign = "+" if net_pnl > 0 else ""
            lines.append(f"")
            lines.append(f"Чистый PnL: <b>{net_sign}{net_pnl:.4f} USDT</b>")
            lines.append(f"├ Биржа PnL: {r_pnl:.4f}")
            lines.append(f"├ Комиссия: {r_fee:.4f}")
            lines.append(f"└ Фандинг (Итог): {r_fund:.4f}")

        lines.extend([
            f"",
            f"Стратегия: {record.strategy} | Плечо: {record.leverage}x",
            f"Объём: {record.quantity} | Фандинг: {record.funding_rate * 100:.2f}%",
        ])

        if record.duration_ms:
            duration_s = record.duration_ms / 1000.0
            lines.append(f"Время в позиции: {duration_s:.3f} сек")

        text = "\n".join(lines)
        await self._send_message(text)

    async def send_funding_alert(self, rates, minutes_left: int):
        """Send warning about upcoming funding for matched tokens."""
        if not self._enabled or not rates:
            return

        lines = [
            f"🔔 <b>ФАНДИНГ ЧЕРЕЗ {minutes_left} МИНУТ</b>",
            f""
        ]

        from collections import defaultdict
        grouped = defaultdict(list)
        for r in rates:
            grouped[r.exchange.upper()].append(r)

        for ex, items in grouped.items():
            for r in items:
                lines.append(f"#{ex} | <b>#{r.symbol}</b>")
                lines.append(f"└ Фандинг: <b>{r.rate * 100:.2f}%</b>")
                lines.append("")

        text = "\n".join(lines).strip()
        await self._send_message(text)

    async def send_alert(self, message: str):
        """Send a generic alert message."""
        text = f"🔔 <b>Funding Sniper</b>\n\n{message}"
        await self._send_message(text)

    async def send_startup(self):
        """Send a startup notification."""
        await self._send_message("🚀 <b>Funding Sniper</b> запущен и готов к работе.")

    async def test_connection(self) -> bool:
        """Test the Telegram connection by sending a test message."""
        return await self._send_message("✅ Тестовое сообщение — подключение работает!")
