from importlib import import_module
from importlib.util import find_spec


def _safe_find_spec(module_name: str):
    try:
        return find_spec(module_name)
    except ModuleNotFoundError:
        return None


def test_build_funding_update_payload_keeps_rates_and_threshold():
    assert _safe_find_spec("ws.contracts.funding") is not None
    funding_contracts = import_module("ws.contracts.funding")

    payload = funding_contracts.build_funding_update_payload(
        [{"symbol": "BTCUSDT"}],
        -0.004,
    )

    assert payload == {"rates": [{"symbol": "BTCUSDT"}], "threshold": -0.004}


def test_build_spread_overview_payload_keeps_current_field_names():
    assert _safe_find_spec("ws.contracts.spread") is not None
    spread_contracts = import_module("ws.contracts.spread")

    payload = spread_contracts.build_spread_overview_payload(
        qualified_items=[{"symbol": "BTCUSDT"}],
        live_items=[{"symbol": "BTCUSDT"}],
        threshold_pct=0.25,
        scanner_started=True,
        live_ws={"connection_state": "Disconnected"},
    )

    assert payload["qualified_items"] == [{"symbol": "BTCUSDT"}]
    assert payload["live_items"] == [{"symbol": "BTCUSDT"}]
    assert payload["threshold_pct"] == 0.25


def test_build_history_payload_preserves_trade_rows_and_total():
    assert _safe_find_spec("ws.contracts.history") is not None
    history_contracts = import_module("ws.contracts.history")

    payload = history_contracts.build_history_payload(
        [{"id": "1"}],
        1,
    )

    assert payload == {"trades": [{"id": "1"}], "total": 1}


def test_build_exchange_status_payload_uses_connections_and_api_keys():
    assert _safe_find_spec("ws.contracts.settings") is not None
    settings_contracts = import_module("ws.contracts.settings")

    payload = settings_contracts.build_exchange_status_payload(
        {"binance": True},
        {"binance": {"has_keys": True}},
    )

    assert payload["connections"]["binance"] is True
    assert payload["api_keys"]["binance"]["has_keys"] is True


def test_build_active_tasks_payload_uses_tasks_key():
    assert _safe_find_spec("ws.contracts.trading") is not None
    trading_contracts = import_module("ws.contracts.trading")

    payload = trading_contracts.build_active_tasks_payload(
        [{"id": "abc"}],
    )

    assert payload == {"tasks": [{"id": "abc"}]}


def test_build_spread_overview_payload_keeps_legacy_items_alias():
    assert _safe_find_spec("ws.contracts.spread") is not None
    spread_contracts = import_module("ws.contracts.spread")

    payload = spread_contracts.build_spread_overview_payload(
        qualified_items=[{"symbol": "BTCUSDT"}],
        live_items=[],
        threshold_pct=0.2,
        scanner_started=False,
        live_ws={"connection_state": "Disconnected"},
    )

    assert payload["items"] == [{"symbol": "BTCUSDT"}]
