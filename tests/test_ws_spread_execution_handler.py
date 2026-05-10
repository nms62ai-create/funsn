import logging

import pytest

from ws.handlers import spread_execution as spread_handler


class _FakeSpreadExecutionService:
    async def open_position(self, payload: dict):
        return {
            "id": "spread-pos-1",
            "canonical_symbol": payload.get("canonical_symbol", "BTCUSDT"),
            "status": "OPEN",
            "direction": payload.get("direction", "BUY_SPREAD"),
            "trace_id": payload.get("client_trace_id"),
            "legs": [],
        }

    async def close_position(self, position_id: str, **kwargs):
        return {
            "id": position_id,
            "canonical_symbol": "BTCUSDT",
            "status": "CLOSED",
            "direction": "BUY_SPREAD",
            "trace_id": kwargs.get("trace_id"),
            "legs": [],
        }


class _FakeCtx:
    def __init__(self):
        self.spread_execution_service = _FakeSpreadExecutionService()


@pytest.mark.asyncio
async def test_handle_open_spread_position_logs_trace_timing(caplog):
    replies = []

    async def _reply(msg_type: str, data: dict):
        replies.append((msg_type, data))

    payload = {
        "canonical_symbol": "BTCUSDT",
        "direction": "BUY_SPREAD",
        "client_trace_id": "trace-open-1",
        "client_clicked_at_ms": 1776713000123,
        "legs": {
            "long_exchange": "binance",
            "short_exchange": "bybit",
        },
    }

    with caplog.at_level(logging.INFO, logger="ws.handlers.spread_execution"):
        await spread_handler.handle_open_spread_position(_FakeCtx(), None, payload, _reply)

    assert replies[0][0] == "spread_position_opened"
    assert "SPREAD_EXECUTION_WS_OPEN_RECEIVED trace_id=trace-open-1" in caplog.text
    assert "SPREAD_EXECUTION_WS_OPEN_COMPLETED trace_id=trace-open-1" in caplog.text
    assert "client_to_ws_ms=" in caplog.text


@pytest.mark.asyncio
async def test_handle_close_spread_position_logs_trace_timing(caplog):
    replies = []

    async def _reply(msg_type: str, data: dict):
        replies.append((msg_type, data))

    payload = {
        "position_id": "spread-pos-1",
        "client_trace_id": "trace-close-1",
        "client_clicked_at_ms": 1776713001123,
    }

    with caplog.at_level(logging.INFO, logger="ws.handlers.spread_execution"):
        await spread_handler.handle_close_spread_position(_FakeCtx(), None, payload, _reply)

    assert replies[0][0] == "spread_position_closed"
    assert "SPREAD_EXECUTION_WS_CLOSE_RECEIVED trace_id=trace-close-1" in caplog.text
    assert "SPREAD_EXECUTION_WS_CLOSE_COMPLETED trace_id=trace-close-1" in caplog.text
    assert "client_to_ws_ms=" in caplog.text
