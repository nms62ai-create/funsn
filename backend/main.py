"""Main application server — aiohttp + WebSocket gateway.

Wires together all modules:
- Auth (login/register)
- Funding Monitor (periodic funding rate collection)
- Task Manager (parallel trade execution)
- Telegram Notifier
- WebSocket gateway for real-time UI communication
"""

import asyncio
import json
import logging
import re
import sys
import time
import uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Optional

from aiohttp import web

# Add backend to path
sys.path.insert(0, str(Path(__file__).resolve().parent))

import config
from app_context import AppContext
from auth.manager import AuthManager
from auth.middleware import auth_middleware, verify_ws_token
from core.spread_aggregator import SpreadAggregator
from core.spread_chart_service import SpreadChartService
from core.spread_execution import SpreadExecutionService
from core.spread_live_bridge import SpreadLiveBridge
from core.spread_event_tracker import SpreadEventTracker
from core.spread_monitor import SpreadMonitor
from core.spread_warm_pool import SpreadWarmPool
from core.spread_symbol_matcher import SpreadSymbolMatcher
from core.exchanges.binance import BinanceAdapter
from core.exchanges.binance_spread_history_provider import BinanceSpreadHistoryProvider
from core.exchanges.bybit import BybitAdapter
from core.exchanges.bybit_spread_history_provider import BybitSpreadHistoryProvider
from core.exchanges.binance_spread_provider import BinanceSpreadProvider
from core.exchanges.bybit_spread_provider import BybitSpreadProvider
from core.funding_monitor import FundingMonitor
from core.lc_observer import FundingObservationService
from executor.task_manager import TaskManager
from notifier.telegram import TelegramNotifier
from storage.crypto import KeyVault
from storage.database import Database
from storage.spread_repository import SpreadRepository
from storage.models import LogEntry, TradeTask, EntryStrategy, TaskState, format_instrument_label
from ws.router import WsRouter

from logging.handlers import RotatingFileHandler


class ExchangeAwareFormatter(logging.Formatter):
    """Use exchange-aligned timestamps when a record provides them."""

    _message_exchange_pattern = re.compile(
        r"(?:\[|instrument=)(binance|bybit):[^\]\s]+",
        re.IGNORECASE,
    )

    @staticmethod
    def _exchange_now_ms(exchange_name: str) -> int | None:
        exchange = exchanges.get(exchange_name) if isinstance(exchanges, dict) else None
        if not exchange:
            return None
        get_time_offset_ms = getattr(exchange, "get_time_offset_ms", None)
        if callable(get_time_offset_ms):
            try:
                return int(time.time() * 1000) + int(get_time_offset_ms())
            except Exception:
                return None
        return None

    def _infer_exchange_name(self, record: logging.LogRecord) -> str | None:
        logger_name = str(getattr(record, "name", ""))
        if logger_name.startswith("core.exchanges.binance"):
            return "binance"
        if logger_name.startswith("core.exchanges.bybit"):
            return "bybit"

        try:
            message = record.getMessage()
        except Exception:
            return None
        match = self._message_exchange_pattern.search(message)
        if match:
            return match.group(1).lower()
        return None

    def formatTime(self, record, datefmt=None):
        exchange_time_ms = getattr(record, "exchange_time_ms", None)
        if exchange_time_ms is not None:
            dt = datetime.fromtimestamp(exchange_time_ms / 1000, tz=timezone.utc)
        else:
            exchange_name = self._infer_exchange_name(record)
            inferred_exchange_ms = self._exchange_now_ms(exchange_name) if exchange_name else None
            if inferred_exchange_ms is not None:
                dt = datetime.fromtimestamp(inferred_exchange_ms / 1000, tz=timezone.utc)
            else:
                dt = datetime.fromtimestamp(record.created, tz=timezone.utc)
        if datefmt:
            return dt.strftime(datefmt)
        return dt.isoformat()

# ─── Logging setup ───────────────────────────────────────
log_formatter = ExchangeAwareFormatter(
    fmt="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S"
)
log_handler_stream = logging.StreamHandler()
log_handler_stream.setFormatter(log_formatter)

log_dir = Path(__file__).resolve().parent.parent / "data"
log_dir.mkdir(exist_ok=True)
log_handler_file = RotatingFileHandler(
    filename=str(log_dir / "app.log"),
    maxBytes=10 * 1024 * 1024,
    backupCount=5,
    encoding="utf-8"
)
log_handler_file.setFormatter(log_formatter)

logging.basicConfig(level=logging.INFO, handlers=[log_handler_stream, log_handler_file])
logger = logging.getLogger("main")

# ─── Global state ────────────────────────────────────────
vault: Optional[KeyVault] = None
db: Optional[Database] = None
auth: Optional[AuthManager] = None
funding_monitor: Optional[FundingMonitor] = None
task_manager: Optional[TaskManager] = None
notifier: Optional[TelegramNotifier] = None
lc_observer_service: Optional[FundingObservationService] = None
spread_monitor: Optional[SpreadMonitor] = None
spread_warm_pool: Optional[SpreadWarmPool] = None
spread_chart_service: Optional[SpreadChartService] = None
spread_live_bridge: Optional[SpreadLiveBridge] = None
spread_execution_service: Optional[SpreadExecutionService] = None
spread_execution_refresh_task: Optional[asyncio.Task] = None
app_context: Optional[AppContext] = None
ws_router: Optional[WsRouter] = None
exchanges: dict = {}

_sent_alerts: set = set()

# Connected WebSocket clients
ws_clients: set[web.WebSocketResponse] = set()


# ═══════════════════════════════════════════════════════════
# WebSocket Gateway
# ═══════════════════════════════════════════════════════════

async def ws_broadcast(msg_type: str, data: dict):
    """Broadcast a message to all connected WebSocket clients."""
    message = json.dumps({"type": msg_type, "data": data})
    dead = set()
    for ws in list(ws_clients):
        try:
            await ws.send_str(message)
        except Exception:
            dead.add(ws)
    ws_clients.difference_update(dead)


async def build_spread_overview_payload() -> dict:
    live_ws = getattr(spread_live_bridge, "state_payload", {
        "canonical_symbol": None,
        "connection_state": "Disconnected",
        "is_valid": False,
        "is_stale": False,
    })
    if not spread_monitor or not getattr(spread_monitor, "is_started", False):
        return {
            "items": [],
            "qualified_items": [],
            "live_items": [],
            "threshold_pct": getattr(spread_monitor, "threshold_pct", config.DEFAULT_SPREAD_THRESHOLD_PCT),
            "scanner_started": False,
            "live_ws": live_ws,
        }
    await _refresh_spread_warm_pool()
    qualified_items = await spread_monitor.get_overview()
    live_items = await spread_monitor.get_live_overview()
    return {
        "items": qualified_items,
        "qualified_items": qualified_items,
        "live_items": live_items,
        "threshold_pct": getattr(spread_monitor, "threshold_pct", config.DEFAULT_SPREAD_THRESHOLD_PCT),
        "scanner_started": True,
        "live_ws": live_ws,
    }


async def on_funding_update(rates):
    """Callback: push funding rates to all connected clients."""
    await ws_broadcast("funding_update", {
        "rates": [r.to_dict() for r in rates],
        "threshold": funding_monitor.threshold,
    })

    # ─── Telegram pre-funding alerts ───
    if not notifier or not notifier.is_enabled:
        return
        
    tg_minutes_str = await db.get_setting("telegram_alert_minutes", "30, 5")
    if not tg_minutes_str:
        return
        
    alert_mins = []
    for x in tg_minutes_str.split(","):
        if x.strip().isdigit():
            alert_mins.append(int(x.strip()))
            
    if not alert_mins:
        return

    now_ms = int(time.time() * 1000)
    
    # Clean up old alerts to prevent memory leak
    to_remove = set()
    for key in _sent_alerts:
        parts = key.split("_")
        if len(parts) >= 4:
            nft = int(parts[2])
            if nft < now_ms:
                to_remove.add(key)
    _sent_alerts.difference_update(to_remove)

    # Filter rates by the unified UI threshold
    filtered_rates = [r for r in rates if r.rate <= funding_monitor.threshold]
    alerts_to_send = {}
    
    for r in filtered_rates:
        time_left_ms = r.next_funding_time - now_ms
        if time_left_ms <= 0:
            continue
            
        time_left_min = time_left_ms / 60000.0
        
        for target_m in alert_mins:
            # Determine if within polling window (target_m +- 0.6 minutes)
            if target_m - 0.6 <= time_left_min <= target_m + 0.6:
                alert_key = f"{r.exchange}_{r.symbol}_{r.next_funding_time}_{target_m}"
                if alert_key not in _sent_alerts:
                    _sent_alerts.add(alert_key)
                    if target_m not in alerts_to_send:
                        alerts_to_send[target_m] = []
                    alerts_to_send[target_m].append(r)
                    
    for target_m, triggered_rates in alerts_to_send.items():
        if hasattr(notifier, "send_funding_alert"):
            await notifier.send_funding_alert(triggered_rates, target_m)


async def on_trade_log(message: str, level: str):
    """Callback: push log entry to all connected clients."""
    await ws_broadcast("log_entry", {
        "message": message,
        "level": level,
    })
    # Also save to database
    await db.save_log(LogEntry(level=level, message=message))


async def on_trade_status(task_id: str, status: dict):
    """Callback: push task status update to all connected clients."""
    instrument = status.get("instrument") or format_instrument_label(
        status.get("exchange", ""),
        status.get("symbol", ""),
    )
    if instrument:
        logger.info(
            f"Broadcasting trade_status for {task_id} [{instrument}]: state={status.get('state')}"
        )
    else:
        logger.info(f"Broadcasting trade_status for {task_id}: state={status.get('state')}")
    await ws_broadcast("trade_status", {
        "task_id": task_id,
        **status,
    })
    # Send Telegram notification for completed trades
    if status.get("state") == "DONE" and notifier and notifier.is_enabled:
        trade_id = status.get("trade_id")
        if trade_id:
            db_trade = await db.get_trade_by_id(trade_id)
            if db_trade:
                from storage.models import TradeRecord
                record = TradeRecord(**{k: v for k, v in db_trade.items()
                                        if k in TradeRecord.__dataclass_fields__})
                await notifier.send_trade_result(record)


def build_runtime_app_context() -> AppContext:
    return AppContext(
        db=db,
        auth=auth,
        funding_monitor=funding_monitor,
        task_manager=task_manager,
        spread_monitor=spread_monitor,
        spread_warm_pool=spread_warm_pool,
        spread_chart_service=spread_chart_service,
        spread_live_bridge=spread_live_bridge,
        spread_execution_service=spread_execution_service,
        notifier=notifier,
        exchanges=exchanges,
    )


async def _refresh_spread_warm_pool() -> None:
    if not spread_warm_pool or not spread_monitor or not getattr(spread_monitor, "is_started", False):
        return
    top_candidates_getter = getattr(spread_monitor, "get_top_candidates", None)
    if callable(top_candidates_getter):
        live_items = await top_candidates_getter(limit=config.SPREAD_WARM_POOL_MAX_SYMBOLS)
    else:
        live_items = await spread_monitor.get_live_overview(limit=config.SPREAD_WARM_POOL_MAX_SYMBOLS)
    spread_warm_pool.update_candidates(
        live_items,
        snapshot_getter=getattr(spread_monitor, "get_latest_snapshot", None),
    )


async def broadcast_spread_execution_updates_once() -> None:
    if not spread_execution_service:
        return
    positions = await spread_execution_service.get_active_positions()
    for position in positions:
        await ws_broadcast("spread_position_update", position)


async def _spread_execution_refresh_loop() -> None:
    try:
        while True:
            try:
                await broadcast_spread_execution_updates_once()
            except Exception:
                logger.exception("Spread execution refresh failed")
            await asyncio.sleep(config.SPREAD_EXECUTION_REFRESH_SECONDS)
    except asyncio.CancelledError:
        raise


def get_ws_router() -> WsRouter:
    global ws_router
    if ws_router is None:
        from ws.handlers.funding import (
            handle_get_funding,
            handle_refresh_funding,
            handle_set_threshold,
        )
        from ws.handlers.history import handle_get_history, handle_get_logs
        from ws.handlers.settings import (
            handle_change_password,
            handle_delete_api_keys,
            handle_get_connection_status,
            handle_get_exchanges_status,
            handle_get_settings,
            handle_save_api_keys,
            handle_save_telegram,
            handle_test_telegram,
        )
        from ws.handlers.spread import (
            handle_connect_spread_ws,
            handle_disconnect_spread_ws,
            handle_get_spread_chart,
            handle_get_spread_history,
            handle_get_spread_overview,
            handle_get_spread_settings,
            handle_get_spread_symbol_details,
            handle_set_spread_threshold,
            handle_start_spread_scanner,
            handle_stop_spread_scanner,
        )
        from ws.handlers.spread_execution import (
            handle_close_spread_position,
            handle_get_active_spread_positions,
            handle_get_spread_position_history,
            handle_open_spread_position,
            handle_recover_spread_position,
        )
        from ws.handlers.trading import (
            handle_create_task,
            handle_emergency_stop,
            handle_get_active_tasks,
            handle_start_task,
            handle_stop_task,
        )

        ws_router = WsRouter({
            "get_funding": handle_get_funding,
            "set_threshold": handle_set_threshold,
            "refresh_funding": handle_refresh_funding,
            "create_task": handle_create_task,
            "start_task": handle_start_task,
            "stop_task": handle_stop_task,
            "emergency_stop": handle_emergency_stop,
            "get_active_tasks": handle_get_active_tasks,
            "get_history": handle_get_history,
            "get_logs": handle_get_logs,
            "save_api_keys": handle_save_api_keys,
            "get_exchanges_status": handle_get_exchanges_status,
            "delete_api_keys": handle_delete_api_keys,
            "save_telegram": handle_save_telegram,
            "test_telegram": handle_test_telegram,
            "get_settings": handle_get_settings,
            "get_spread_overview": handle_get_spread_overview,
            "start_spread_scanner": handle_start_spread_scanner,
            "stop_spread_scanner": handle_stop_spread_scanner,
            "connect_spread_ws": handle_connect_spread_ws,
            "disconnect_spread_ws": handle_disconnect_spread_ws,
            "get_spread_history": handle_get_spread_history,
            "get_spread_chart": handle_get_spread_chart,
            "get_spread_symbol_details": handle_get_spread_symbol_details,
            "get_spread_settings": handle_get_spread_settings,
            "set_spread_threshold": handle_set_spread_threshold,
            "open_spread_position": handle_open_spread_position,
            "close_spread_position": handle_close_spread_position,
            "recover_spread_position": handle_recover_spread_position,
            "get_active_spread_positions": handle_get_active_spread_positions,
            "get_spread_position_history": handle_get_spread_position_history,
            "change_password": handle_change_password,
            "get_connection_status": handle_get_connection_status,
        })
    return ws_router


async def handle_ws_message(ws: web.WebSocketResponse, msg_data: str):
    """Process an incoming WebSocket message from the UI."""
    try:
        msg = json.loads(msg_data)
    except json.JSONDecodeError:
        return

    msg_type = msg.get("type", "")
    req_id = msg.get("request_id", "")

    async def reply(resp_type: str, resp_data: dict):
        response = {"type": resp_type, "data": resp_data}
        if req_id:
            response["request_id"] = req_id
        try:
            await ws.send_json(response)
        except (ConnectionResetError, RuntimeError):
            logger.debug("Skipping WS reply on closing transport: %s", resp_type)
            raise

    router = get_ws_router()

    try:
        if router.can_handle(msg_type):
            await router.handle_message(build_runtime_app_context(), ws, msg_data)
            return
        await reply("error", {"message": f"Unknown message type: {msg_type}"})

    except Exception as e:
        logger.error(f"WS message handler error: {e}")
        try:
            await reply("error", {"message": str(e)})
        except (ConnectionResetError, RuntimeError):
            return


# ═══════════════════════════════════════════════════════════
# HTTP Routes
# ═══════════════════════════════════════════════════════════

async def handle_login(request: web.Request) -> web.Response:
    """POST /api/login — authenticate and return JWT token."""
    data = await request.json()
    username = data.get("username", "")
    password = data.get("password", "")

    try:
        result = await auth.login(username, password)
        response = web.json_response(result)
        response.set_cookie("token", result["token"],
                            max_age=86400, httponly=True, samesite="Strict")
        return response
    except ValueError as e:
        return web.json_response({"error": str(e)}, status=401)


async def handle_register(request: web.Request) -> web.Response:
    """POST /api/register — create new user."""
    data = await request.json()
    username = data.get("username", "")
    password = data.get("password", "")

    try:
        result = await auth.register(username, password)
        return web.json_response(result)
    except ValueError as e:
        return web.json_response({"error": str(e)}, status=400)


async def handle_websocket(request: web.Request) -> web.WebSocketResponse:
    """GET /ws — WebSocket endpoint for real-time UI communication."""
    ws = web.WebSocketResponse(heartbeat=30)
    await ws.prepare(request)

    # Authenticate via token query param or first message
    token = request.query.get("token", "")
    if not token:
        # Wait for auth message
        try:
            first_msg = await asyncio.wait_for(ws.receive_str(), timeout=10)
            data = json.loads(first_msg)
            if data.get("type") == "auth":
                token = data.get("data", {}).get("token", "")
        except Exception:
            await ws.close(code=4001, message=b"Auth timeout")
            return ws

    payload = verify_ws_token(token)
    if not payload:
        await ws.close(code=4002, message=b"Invalid token")
        return ws

    # Authenticated — add to clients
    ws_clients.add(ws)
    logger.info(f"WS client connected: {payload.get('username')} "
                f"(total: {len(ws_clients)})")

    # Send initial data
    try:
        rates = funding_monitor.get_current_rates()
        await ws.send_json({
            "type": "init",
            "data": {
                "funding": {
                    "rates": [r.to_dict() for r in rates],
                    "threshold": funding_monitor.threshold,
                },
                "spread": {
                    **(await build_spread_overview_payload()),
                },
                "exchanges": funding_monitor.get_exchanges_status(),
                "active_tasks": task_manager.get_active_tasks(),
            }
        })
    except Exception as e:
        logger.error(f"WS init error: {e}")

    # Message loop
    try:
        async for msg in ws:
            if msg.type == web.WSMsgType.TEXT:
                await handle_ws_message(ws, msg.data)
            elif msg.type == web.WSMsgType.ERROR:
                logger.error(f"WS error: {ws.exception()}")
    finally:
        ws_clients.discard(ws)
        logger.info(f"WS client disconnected (total: {len(ws_clients)})")

    return ws


# ═══════════════════════════════════════════════════════════
# App Lifecycle
# ═══════════════════════════════════════════════════════════

async def on_tg_help_command(chat_id: str, text: str):
    """List available Telegram commands."""
    if not notifier:
        return

    await notifier._send_message(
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
    )


async def on_tg_stat_command(chat_id: str, text: str):
    """Show trade count and net PnL for one exchange symbol."""
    if not db or not notifier:
        return

    parts = text.split()
    if len(parts) < 3:
        await notifier._send_message("⚠️ Укажите биржу и символ: <code>/stat [биржа] [символ]</code>")
        return

    exchange = parts[1].lower()
    symbol = parts[2].upper()
    stats = await _get_tg_symbol_trade_stats(exchange, symbol)
    trade_count = int(stats.get("trade_count", 0) or 0)
    net_pnl = float(stats.get("net_pnl", 0.0) or 0.0)
    sign = "+" if net_pnl > 0 else ""

    await notifier._send_message(
        f"📊 <b>Статистика {exchange}:{symbol}</b>\n"
        f"Сделок: <b>{trade_count}</b>\n"
        f"Чистый PnL: <b>{sign}{net_pnl:.4f} USDT</b>"
    )


async def _get_tg_symbol_trade_stats(exchange: str, symbol: str) -> dict:
    exchange_key = str(exchange or "").lower()
    symbol_key = str(symbol or "").upper()
    raw_db = getattr(db, "_db", None)
    if raw_db is not None:
        cursor = await raw_db.execute(
            """SELECT
                   COUNT(*) AS trade_count,
                   COALESCE(SUM(
                       COALESCE(pnl, 0) + COALESCE(fee, 0) + COALESCE(funding_paid, 0)
                   ), 0) AS net_pnl
               FROM trades
               WHERE lower(exchange) = lower(?) AND upper(symbol) = upper(?)""",
            (exchange_key, symbol_key),
        )
        row = await cursor.fetchone()
        return {
            "trade_count": int(row["trade_count"] or 0),
            "net_pnl": float(row["net_pnl"] or 0.0),
        }

    trade_count = 0
    net_pnl = 0.0
    limit = 500
    offset = 0

    while True:
        rows = await db.get_trades(limit=limit, offset=offset)
        if not rows:
            break
        for row in rows:
            if str(row.get("exchange", "")).lower() != exchange_key:
                continue
            if str(row.get("symbol", "")).upper() != symbol_key:
                continue
            trade_count += 1
            net_pnl += (
                float(row.get("pnl") or 0.0)
                + float(row.get("fee") or 0.0)
                + float(row.get("funding_paid") or 0.0)
            )
        if len(rows) < limit:
            break
        offset += limit

    return {"trade_count": trade_count, "net_pnl": net_pnl}


async def on_tg_status_command(chat_id: str, text: str):
    """Handle /status command from Telegram."""
    if not funding_monitor or not notifier:
        return
        
    rates = funding_monitor.get_current_rates()
    if not rates:
        await notifier._send_message("ℹ️ Нет активных фандингов, проходящих по текущему фильтру.\n\n"+
                                     "Чтобы добавить задачу вручную используйте: /task")
        return
        
    lines = ["📊 <b>Текущие топ фандинги:</b>\n"]
    
    from collections import defaultdict
    grouped = defaultdict(list)
    for r in rates:
        grouped[r.exchange.upper()].append(r)
        
    now_ms = int(time.time() * 1000)
    for ex, items in grouped.items():
        for r in items[:15]:  # Limit to top 15 to avoid exceeding Telegram msg limits
            mins_left = max(0, int((r.next_funding_time - now_ms) / 60000))
            lines.append(f"#{ex} | <b>#{r.symbol}</b>")
            lines.append(f"└ Фандинг: <b>{r.rate * 100:.2f}%</b> (через {mins_left} мин)")
            lines.append("")
            
    lines.append("\n💡 <i>Команды:</i>")
    lines.append("🚀 <code>/task [EX] [SYM] [T0] [BUDGET] [PROFIT_%] [STRAT] [LEV] [FF_%]</code>")
    lines.append("🛑 <code>/stop</code> — отмена всех задач")
    lines.append("🗂 <code>/tasks</code> — список активных задач")
    
    text = "\n".join(lines).strip()
    await notifier._send_message(text)

async def on_tg_tasks_command(chat_id: str, text: str):
    """List active tasks."""
    if not task_manager or not notifier: return
    tasks = task_manager.get_active_tasks()
    if not tasks:
        await notifier._send_message("📭 Активных задач нет.")
        return
    
    lines = ["📝 <b>Активные задачи:</b>\n"]
    for t in tasks:
        t0_str = datetime.fromisoformat(t["t0_time"]).strftime("%H:%M:%S")
        status = t["state"]
        short_id = t["id"][:8]
        lines.append(f"<code>{short_id}</code> | <b>{t['symbol']}</b>")
        lines.append(f"└ {t0_str} | {t['quantity']} шт | {status}")
    
    await notifier._send_message("\n".join(lines))

async def on_tg_cancel_command(chat_id: str, text: str):
    """Cancel task by ID."""
    if not task_manager or not notifier: return
    parts = text.split()
    if len(parts) < 2:
        await notifier._send_message("⚠️ Укажите ID задачи: <code>/cancel [ID]</code>")
        return
    
    target_id = parts[1].strip()
    # Try to find task by short ID
    tasks = task_manager.get_active_tasks()
    match = None
    for t in tasks:
        if t["id"].startswith(target_id):
            match = t["id"]
            break
    
    if match:
        await task_manager.stop_task(match)
        await notifier._send_message(f"🛑 Задача <code>{target_id}</code> отменена.")
    else:
        await notifier._send_message(f"❌ Задач с ID <code>{target_id}</code> не найдено.")

async def on_tg_cancel_all_command(chat_id: str, text: str):
    """Cancel all active tasks."""
    if not task_manager or not notifier: return
    count = len(task_manager.get_active_tasks())
    await task_manager.stop_all()
    await notifier._send_message(f"🛑 Все задачи ({count}) отменены.")

def _apply_l1_defaults(task: TradeTask) -> None:
    task.lc_ladder_count = 3
    task.lc_ladder_weights = [0.2, 0.3, 0.5]
    task.lc_placement_offset_ms = 100
    task.lc_stop_loss_pct = 0.01
    task.lc_take_profit_factor = 0.8
    task.lc_profit_activation = 0.0
    task.lc_profit_lock = 0.0
    task.lc_zone_width_pct = 0.8
    task.lc_blackout_s = 1.0
    task.lc_history_source = "all"
    task.lc_heatmap_threshold = 8.0
    task.lc_management_timeout_s = 3.0
    task.lc_test_mode = False
    task.lc_test_drop_multiple = 1.0


async def _send_l1_task_format_hint() -> None:
    await _send_l1_task_template()


async def _send_l1_task_template() -> None:
    await notifier._send_message(
        "📝 <b>Создание задачи L1:</b>\n\n"
        "Формат:\n<code>/task binance [символ] [время] [бюджет_$] [funding_%] L1 [плечо]</code>\n\n"
        "Пример:\n<code>/task binance BSBUSDT 23:59 100 0.8 L1 10</code>"
    )


def _apply_w_defaults(task: TradeTask) -> None:
    task.wall_baseline_seconds = 20.0
    task.wall_entry_window_ms = 250
    task.wall_danger_window_seconds = 2.0
    task.wall_position_timeout_seconds = 10.0
    task.wall_baseline_band_pct = 1.0
    task.wall_min_bid_multiplier = 2.0
    task.wall_ioc_offset_pct = 0.03
    task.wall_min_drop_pct = 0.0
    task.wall_sdk_mode = "log_only"


async def _send_w_task_template() -> None:
    await notifier._send_message(
        "Bybit W task format:\n"
        "<code>/taskw [coin] [time] [budget_$] [funding_%] [leverage]</code>\n\n"
        "Example:\n<code>/taskw LABUSDT 23:59:59 100 1.0 5</code>\n\n"
        "Defaults: entry_window=250ms, bid_x=2, danger=2s, timeout=10s, sdk=log_only"
    )


def _parse_tg_t0(time_str: str) -> datetime:
    now_utc = datetime.now(timezone.utc)
    if "T" in time_str:
        parsed = datetime.fromisoformat(time_str)
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)

    time_parts = time_str.split(":")
    h = int(time_parts[0])
    m = int(time_parts[1])
    s = 0
    ms = 0
    if len(time_parts) > 2:
        sec_part = time_parts[2]
        if "." in sec_part:
            s_str, ms_str = sec_part.split(".", 1)
            s = int(s_str)
            ms = int(ms_str.ljust(6, "0")[:6])
        else:
            s = int(sec_part)
    t0 = now_utc.replace(hour=h, minute=m, second=s, microsecond=ms)
    if t0 < now_utc:
        t0 += timedelta(days=1)
    return t0


async def on_tg_taskw_command(chat_id: str, text: str):
    """Create a Bybit W task via Telegram."""
    if not task_manager or not notifier:
        return

    parts = text.split()
    if len(parts) != 6:
        await _send_w_task_template()
        return

    try:
        ex_name = "bybit"
        symbol = parts[1].upper()
        t0 = _parse_tg_t0(parts[2])
        budget = float(parts[3])
        funding_pct = abs(float(parts[4].replace("%", "")))
        leverage = int(parts[5])

        exchange = exchanges.get(ex_name)
        if not exchange:
            await notifier._send_message("Bybit exchange is not configured.")
            return

        mark_price = await exchange.get_mark_price(symbol)
        if not mark_price:
            await notifier._send_message(f"Could not get mark price for {symbol}.")
            return

        info = await exchange.get_exchange_info(symbol)
        if not info:
            await notifier._send_message(f"Could not get exchange info for {symbol}.")
            return

        raw_qty = budget / mark_price
        step_size = info.get("step_size", 0.1)
        quantity = round(raw_qty / step_size) * step_size
        quantity = round(quantity, info.get("quantity_precision", 3))
        if quantity <= 0:
            await notifier._send_message(f"Quantity is too small: {quantity}")
            return

        task = TradeTask(
            id=str(uuid.uuid4()),
            exchange=ex_name,
            symbol=symbol,
            t0_time=t0,
            quantity=float(quantity),
            funding_rate=funding_pct / 100.0,
            strategy=EntryStrategy.BYBIT_WALL_LONG,
            leverage=leverage,
            ff_pct=0.0,
            notional_usdt=float(budget),
            tick_size=info.get("tick_size", 0.01),
        )
        _apply_w_defaults(task)

        logger.info(f"Telegram W task created: {symbol} @ bybit (ID: {task.id[:8]})")
        await task_manager.add_task(task)
        await notifier._send_message(
            f"Task created: Bybit W\n"
            f"{symbol} | {t0.strftime('%H:%M:%S.%f')[:-3]} UTC\n"
            f"Budget: {budget}$ | Qty: {quantity}\n"
            f"Funding: {funding_pct}% | Leverage: {leverage}x\n"
            "Defaults: entry_window=250ms | bid_x=2 | danger=2s | timeout=10s | sdk=log_only\n"
            f"ID: <code>{task.id[:8]}</code>"
        )
    except ValueError as exc:
        await notifier._send_message(f"Invalid /taskw parameters: {exc}")
    except Exception as exc:
        logger.exception("Error in /taskw command")
        await notifier._send_message(f"Critical /taskw error: {exc}")


async def on_tg_task_command(chat_id: str, text: str):
    """Manually create a task via Telegram."""
    if not task_manager or not notifier: return
    
    parts = text.split()
    if len(parts) == 2 and parts[1].lower() == "l1":
        await _send_l1_task_template()
        return

    # /task [EX] [SYMBOL] [TIME] [BUDGET] [PROFIT%] [STRAT] [LEV] [FF%]
    if len(parts) < 8:
        help_msg = (
            "📝 <b>Создание задачи вручную:</b>\n\n"
            "Формат:\n<code>/task [биржа] [символ] [время] [бюджет_$] [профит_%] [стратегия] [плечо] [FF_%]</code>\n\n"
            "Пример:\n<code>/task binance DUSDT 23:59 100 0.4 D 10 0.8</code>"
        )
        await notifier._send_message(help_msg)
        return

    try:
        ex_name = parts[1].lower()
        symbol = parts[2].upper()
        time_str = parts[3]
        budget = float(parts[4])
        target_profit_pct = abs(float(parts[5].replace("%", "")))
        strategy_char = parts[6].upper()
        strategy = EntryStrategy(strategy_char)
        leverage = int(parts[7])
        is_l1 = strategy == EntryStrategy.LIQUIDITY_CATCH_SIMPLE
        if is_l1:
            if ex_name != "binance":
                await notifier._send_message("L1 is available only on Binance.")
                return
            if len(parts) != 8:
                await _send_l1_task_format_hint()
                return
            ff_pct_value = 0.0
        else:
            ff_pct_value = abs(float(parts[8].replace("%", ""))) if len(parts) > 8 else 0.0
        
        exchange = exchanges.get(ex_name)
        if not exchange:
            await notifier._send_message(f"❌ Биржа <code>{ex_name}</code> не поддерживается.")
            return

        # 1. Parse Time
        now_utc = datetime.now(timezone.utc)
        try:
            if "T" in time_str:
                t0 = datetime.fromisoformat(time_str).replace(tzinfo=timezone.utc)
            else:
                # Support HH:MM, HH:MM:SS, HH:MM:SS.mmm
                parts = time_str.split(":")
                h = int(parts[0])
                m = int(parts[1])
                s = 0
                ms = 0
                if len(parts) > 2:
                    sec_part = parts[2]
                    if "." in sec_part:
                        s_str, ms_str = sec_part.split(".")
                        s = int(s_str)
                        # Pad milliseconds to 6 digits for microseconds
                        ms = int(ms_str.ljust(6, '0')[:6])
                    else:
                        s = int(sec_part)
                
                t0 = now_utc.replace(hour=h, minute=m, second=s, microsecond=ms)
                if t0 < now_utc:
                    t0 += timedelta(days=1)
        except Exception:
            await notifier._send_message("❌ Неверный формат времени. Используйте HH:MM, HH:MM:SS или HH:MM:SS.mmm")
            return

        # 2. Get Mark Price & Tick Size
        mark_price = await exchange.get_mark_price(symbol)
        if not mark_price:
            await notifier._send_message(f"❌ Не удалось получить цену для {symbol}. Проверьте символ.")
            return
            
        info = await exchange.get_exchange_info(symbol)
        if not info:
            await notifier._send_message(f"❌ Не удалось получить параметры инструмента для {symbol}.")
            return
        
        # 3. Calculate Quantity
        raw_qty = budget / mark_price
        # Align with step_size
        step_size = info.get("step_size", 0.1)
        quantity = round(raw_qty / step_size) * step_size
        quantity = round(quantity, info.get("quantity_precision", 3))

        if quantity <= 0:
            await notifier._send_message(f"❌ Слишком маленький объем: {quantity}")
            return

        # 4. Create Task
        task = TradeTask(
            id=str(uuid.uuid4()),
            exchange=ex_name,
            symbol=symbol,
            t0_time=t0,
            quantity=float(quantity),
            funding_rate=target_profit_pct / 100.0,
            strategy=strategy,
            leverage=leverage,
            ff_pct=ff_pct_value / 100.0,
            notional_usdt=float(budget),
            tick_size=info.get("tick_size", 0.01)
        )
        if is_l1:
            _apply_l1_defaults(task)
        
        logger.info(f"Telegram task created: {symbol} @ {ex_name} (ID: {task.id[:8]})")
        await task_manager.add_task(task)
        if is_l1:
            await notifier._send_message(
                f"✅ <b>Задача создана!</b>\n"
                f"💎 {symbol} | {t0.strftime('%H:%M:%S.%f')[:-3]} UTC\n"
                "Binance стратегия L1\n"
                f"💰 {quantity} шт (общий объем: {budget}$)\n"
                f"🎯 Funding: {target_profit_pct}% | Плечо: {leverage}x\n"
                f"ID: <code>{task.id[:8]}</code>"
            )
        else:
            await notifier._send_message(
                f"✅ <b>Задача создана!</b>\n"
                f"💎 {symbol} | {t0.strftime('%H:%M:%S.%f')[:-3]} UTC\n"
                f"💰 {quantity} шт (общий объем: {budget}$)\n"
                f"🎯 Цель: {target_profit_pct}% профита | FF: {ff_pct_value}% | Плечо: {leverage}x\n"
                f"ID: <code>{task.id[:8]}</code>"
            )
        
    except ValueError as e:
        await notifier._send_message(f"❌ Ошибка в параметрах: {e}")
    except Exception as e:
        logger.exception("Error in /task command")
        await notifier._send_message(f"❌ Критическая ошибка: {e}")

async def on_startup(app: web.Application):
    """Initialize all modules on server startup."""
    global vault, db, auth, funding_monitor, task_manager, notifier, lc_observer_service, spread_monitor, spread_warm_pool, spread_chart_service, spread_live_bridge, spread_execution_service, spread_execution_refresh_task, app_context, exchanges

    logger.info("=" * 50)
    logger.info("  sniper-v4 starting...")
    logger.info("=" * 50)

    if config.JWT_SECRET == config.JWT_SECRET_DEFAULT:
        logger.warning("!" * 50)
        logger.warning("  WARNING: Using default JWT_SECRET!")
        logger.warning("  Please change it in .env before production use.")
        logger.warning("!" * 50)

    # 1. Storage
    vault = KeyVault(config.MASTER_KEY_PATH)
    db = Database(config.DB_PATH, vault)
    await db.connect()
    logger.info("Database connected")

    # 2. Auth
    auth = AuthManager(db)
    await auth.ensure_default_user()
    logger.info("Auth subsystem ready")

    # 3. Exchanges
    binance = BinanceAdapter()
    await binance.connect()
    exchanges["binance"] = binance

    bybit = BybitAdapter()
    await bybit.connect()
    exchanges["bybit"] = bybit

    # Load saved API keys
    keys = await db.get_api_keys("binance")
    if keys:
        binance.set_credentials(keys["public_key"], keys["secret_key"])
        logger.info("Binance API keys loaded")

    bybit_keys = await db.get_api_keys("bybit")
    if bybit_keys:
        bybit.set_credentials(bybit_keys["public_key"], bybit_keys["secret_key"])
        logger.info("Bybit API keys loaded")

    # 4. Funding Monitor
    funding_monitor = FundingMonitor(exchanges)
    funding_monitor.subscribe(on_funding_update)
    lc_observer_service = FundingObservationService(db, exchanges)
    funding_monitor.subscribe(lc_observer_service.handle_funding_rates)
    await funding_monitor.start()
    logger.info("Funding monitor started")

    # 5. Task Manager
    task_manager = TaskManager(exchanges, db)
    task_manager.set_log_callback(on_trade_log)
    task_manager.set_status_callback(on_trade_status)
    set_entry_funding_rate_lookup = getattr(task_manager, "set_entry_funding_rate_lookup", None)
    if callable(set_entry_funding_rate_lookup):
        set_entry_funding_rate_lookup(funding_monitor.get_latest_rate)
    logger.info("Task manager ready")

    # 6. Spread Monitor
    spread_repository = SpreadRepository(db)
    spread_monitor = SpreadMonitor(
        repository=spread_repository,
        matcher=SpreadSymbolMatcher(),
        tracker=SpreadEventTracker(),
        aggregator=SpreadAggregator(),
        binance_provider=BinanceSpreadProvider(binance),
        bybit_provider=BybitSpreadProvider(bybit),
        threshold_pct=config.DEFAULT_SPREAD_THRESHOLD_PCT,
        poll_interval_seconds=config.SPREAD_MONITOR_INTERVAL_SECONDS,
    )
    logger.info("Spread monitor ready (lazy start)")
    spread_warm_pool = SpreadWarmPool(max_symbols=config.SPREAD_WARM_POOL_MAX_SYMBOLS)
    logger.info("Spread warm pool ready")
    spread_chart_service = SpreadChartService(
        repository=spread_repository,
        binance_history_provider=BinanceSpreadHistoryProvider(binance),
        bybit_history_provider=BybitSpreadHistoryProvider(bybit),
    )
    logger.info("Spread chart service ready")
    spread_execution_service = SpreadExecutionService(
        repository=spread_repository,
        exchanges=exchanges,
    )
    logger.info("Spread execution service ready")
    spread_execution_refresh_task = asyncio.create_task(_spread_execution_refresh_loop())
    logger.info("Spread execution refresh loop ready")

    async def _publish_spread_live_update(payload: dict):
        await ws_broadcast("spread_live_update", payload)

    async def _seed_spread_live_snapshot(canonical_symbol: str):
        warm_snapshot_getter = getattr(spread_warm_pool, "get_seed_snapshot", None)
        if callable(warm_snapshot_getter):
            warm_snapshot = warm_snapshot_getter(canonical_symbol)
            if warm_snapshot is not None:
                return warm_snapshot

        snapshot_getter = getattr(spread_monitor, "get_latest_snapshot", None)
        if callable(snapshot_getter):
            snapshot = snapshot_getter(canonical_symbol)
            if snapshot is not None:
                return snapshot

        symbol = str(canonical_symbol or "").upper()
        binance_rows = await binance.get_market_tickers()
        bybit_rows = await bybit.get_market_tickers()
        binance_market = next((row for row in binance_rows if str(row.get("symbol", "")).upper() == symbol), None)
        bybit_market = next((row for row in bybit_rows if str(row.get("symbol", "")).upper() == symbol), None)
        if not binance_market or not bybit_market:
            return None

        observed_at = datetime.now(timezone.utc)
        return SimpleNamespace(
            timestamp=observed_at,
            binance_bid=binance_market.get("bid"),
            binance_ask=binance_market.get("ask"),
            bybit_bid=bybit_market.get("bid"),
            bybit_ask=bybit_market.get("ask"),
            binance_last=binance_market.get("last"),
            bybit_last=bybit_market.get("last"),
        )

    spread_live_bridge = SpreadLiveBridge(
        binance_adapter=binance,
        bybit_adapter=bybit,
        publish_callback=_publish_spread_live_update,
        seed_snapshot_provider=_seed_spread_live_snapshot,
        throttle_ms=config.SPREAD_LIVE_THROTTLE_MS,
    )
    logger.info("Spread live bridge ready")

    # 7. Telegram Notifier
    tg_token = await db.get_setting("telegram_bot_token")
    tg_chat = await db.get_setting("telegram_chat_id")
    notifier = TelegramNotifier(tg_token, tg_chat)
    notifier.on_command("/status", on_tg_status_command)
    notifier.on_command("/tasks", on_tg_tasks_command)
    notifier.on_command("/cancel", on_tg_cancel_command)
    notifier.on_command("/stop", on_tg_cancel_all_command)
    notifier.on_command("/task", on_tg_task_command)
    notifier.on_command("/taskw", on_tg_taskw_command)
    notifier.on_command("/help", on_tg_help_command)
    notifier.on_command("/stat", on_tg_stat_command)
    await notifier.start()
    if notifier.is_enabled:
        await notifier.send_startup()
        logger.info("Telegram notifier enabled")
    else:
        logger.info("Telegram notifier disabled (no credentials)")

    app_context = AppContext(
        db=db,
        auth=auth,
        funding_monitor=funding_monitor,
        task_manager=task_manager,
        spread_monitor=spread_monitor,
        spread_warm_pool=spread_warm_pool,
        spread_chart_service=spread_chart_service,
        spread_live_bridge=spread_live_bridge,
        spread_execution_service=spread_execution_service,
        notifier=notifier,
        exchanges=exchanges,
    )
    try:
        app["context"] = app_context
    except Exception:
        pass

    logger.info("=" * 50)
    logger.info(f"  Server running on http://{config.HOST}:{config.PORT}")
    logger.info("=" * 50)


async def on_shutdown(app: web.Application):
    """Clean up all modules on server shutdown."""
    logger.info("Shutting down...")

    if task_manager:
        await task_manager.stop_all()

    if spread_execution_refresh_task and not spread_execution_refresh_task.done():
        spread_execution_refresh_task.cancel()
        try:
            await spread_execution_refresh_task
        except asyncio.CancelledError:
            pass

    if funding_monitor:
        await funding_monitor.stop()

    if lc_observer_service:
        await lc_observer_service.stop()

    if spread_monitor:
        await spread_monitor.stop()

    if spread_live_bridge:
        await spread_live_bridge.disconnect()

    for ex in exchanges.values():
        await ex.disconnect()

    if notifier:
        await notifier.stop()

    # Close all WebSocket clients
    for ws in set(ws_clients):
        await ws.close()

    if db:
        await db.close()

    logger.info("Shutdown complete")


def create_app() -> web.Application:
    """Create and configure the aiohttp application."""
    app = web.Application(middlewares=[auth_middleware])

    # API routes
    app.router.add_post("/api/login", handle_login)
    app.router.add_post("/api/register", handle_register)
    app.router.add_get("/ws", handle_websocket)

    # Static files (frontend)
    frontend_dir = Path(__file__).resolve().parent.parent / "frontend"
    if frontend_dir.exists():
        # Serve login.html at root for unauthenticated users
        app.router.add_get("/login.html", lambda r: web.FileResponse(
            frontend_dir / "login.html"))
        # Serve index.html for authenticated users
        app.router.add_get("/", lambda r: web.FileResponse(
            frontend_dir / "index.html"))
        app.router.add_get("/index.html", lambda r: web.FileResponse(
            frontend_dir / "index.html"))
        # Static assets
        app.router.add_static("/css/", frontend_dir / "css", name="css")
        app.router.add_static("/js/", frontend_dir / "js", name="js")
        if (frontend_dir / "vendor").exists():
            app.router.add_static("/vendor/", frontend_dir / "vendor", name="vendor")

    # Lifecycle hooks
    app.on_startup.append(on_startup)
    app.on_shutdown.append(on_shutdown)

    return app


if __name__ == "__main__":
    app = create_app()
    web.run_app(app, host=config.HOST, port=config.PORT)
