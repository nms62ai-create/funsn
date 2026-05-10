import logging
import time
import uuid

from ws.contracts.spread_execution import (
    build_active_spread_positions_payload,
    build_spread_position_history_payload,
    build_spread_position_payload,
)

logger = logging.getLogger(__name__)


def _trace_id_from_payload(data: dict, prefix: str) -> str:
    trace_id = str(data.get("client_trace_id", "") or "").strip()
    if trace_id:
        return trace_id
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def _optional_int(value):
    try:
        return int(value)
    except Exception:
        return None


def _non_negative_latency(now_ms: int, client_clicked_at_ms: int | None) -> int | None:
    if client_clicked_at_ms is None:
        return None
    return max(0, int(now_ms) - int(client_clicked_at_ms))


async def handle_open_spread_position(ctx, ws, data, reply):
    if not getattr(ctx, "spread_execution_service", None):
        await reply("error", {"message": "Spread execution unavailable"})
        return
    trace_id = _trace_id_from_payload(data, "spread-open")
    client_clicked_at_ms = _optional_int(data.get("client_clicked_at_ms"))
    now_ms = int(time.time() * 1000)
    client_to_ws_ms = _non_negative_latency(now_ms, client_clicked_at_ms)
    started_at = time.perf_counter()
    data = {**data, "client_trace_id": trace_id}
    logger.info(
        "SPREAD_EXECUTION_WS_OPEN_RECEIVED trace_id=%s canonical_symbol=%s direction=%s client_clicked_at_ms=%s client_to_ws_ms=%s",
        trace_id,
        str(data.get("canonical_symbol", "") or "").upper(),
        str(data.get("direction", "") or ""),
        client_clicked_at_ms,
        client_to_ws_ms,
    )
    payload = await ctx.spread_execution_service.open_position(data)
    logger.info(
        "SPREAD_EXECUTION_WS_OPEN_COMPLETED trace_id=%s position_id=%s status=%s elapsed_ms=%s",
        trace_id,
        str(payload.get("id", "") or ""),
        str(payload.get("status", "") or ""),
        int((time.perf_counter() - started_at) * 1000),
    )
    await reply("spread_position_opened", build_spread_position_payload(payload))


async def handle_close_spread_position(ctx, ws, data, reply):
    if not getattr(ctx, "spread_execution_service", None):
        await reply("error", {"message": "Spread execution unavailable"})
        return
    position_id = str(data.get("position_id", "") or "")
    trace_id = _trace_id_from_payload(data, "spread-close")
    client_clicked_at_ms = _optional_int(data.get("client_clicked_at_ms"))
    now_ms = int(time.time() * 1000)
    client_to_ws_ms = _non_negative_latency(now_ms, client_clicked_at_ms)
    started_at = time.perf_counter()
    logger.info(
        "SPREAD_EXECUTION_WS_CLOSE_RECEIVED trace_id=%s position_id=%s client_clicked_at_ms=%s client_to_ws_ms=%s",
        trace_id,
        position_id,
        client_clicked_at_ms,
        client_to_ws_ms,
    )
    payload = await ctx.spread_execution_service.close_position(
        position_id,
        trace_id=trace_id,
        client_clicked_at_ms=client_clicked_at_ms,
    )
    logger.info(
        "SPREAD_EXECUTION_WS_CLOSE_COMPLETED trace_id=%s position_id=%s status=%s elapsed_ms=%s",
        trace_id,
        str(payload.get("id", "") or position_id),
        str(payload.get("status", "") or ""),
        int((time.perf_counter() - started_at) * 1000),
    )
    await reply("spread_position_closed", build_spread_position_payload(payload))


async def handle_recover_spread_position(ctx, ws, data, reply):
    if not getattr(ctx, "spread_execution_service", None):
        await reply("error", {"message": "Spread execution unavailable"})
        return
    position_id = str(data.get("position_id", "") or "")
    payload = await ctx.spread_execution_service.recover_position(position_id)
    await reply("spread_position_recovered", build_spread_position_payload(payload))


async def handle_get_active_spread_positions(ctx, ws, data, reply):
    if not getattr(ctx, "spread_execution_service", None):
        await reply("active_spread_positions", build_active_spread_positions_payload([]))
        return
    items = await ctx.spread_execution_service.get_active_positions()
    await reply("active_spread_positions", build_active_spread_positions_payload(items))


async def handle_get_spread_position_history(ctx, ws, data, reply):
    if not getattr(ctx, "spread_execution_service", None):
        await reply("spread_position_history", build_spread_position_history_payload([]))
        return
    limit = int(data.get("limit", 50))
    items = await ctx.spread_execution_service.get_position_history(limit=limit)
    await reply("spread_position_history", build_spread_position_history_payload(items))
