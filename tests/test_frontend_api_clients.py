from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_spread_scanner_uses_spread_api_client():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "SpreadApi." in js
    assert "WS.request('get_spread_overview'" not in js
    assert 'WS.request("get_spread_overview"' not in js


def test_trading_tab_uses_trading_api_client():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "TradingApi." in js
    assert "WS.request('create_task'" not in js
    assert "WS.request('start_task'" not in js


def test_frontend_api_client_files_exist():
    assert (ROOT / "frontend" / "js" / "api" / "funding-api.js").exists()
    assert (ROOT / "frontend" / "js" / "api" / "trading-api.js").exists()
    assert (ROOT / "frontend" / "js" / "api" / "spread-api.js").exists()
    assert (ROOT / "frontend" / "js" / "api" / "settings-api.js").exists()
    assert (ROOT / "frontend" / "js" / "api" / "history-api.js").exists()


def test_spread_api_exposes_execution_methods():
    js = (ROOT / "frontend" / "js" / "api" / "spread-api.js").read_text(encoding="utf-8")

    assert "open_spread_position" in js
    assert "close_spread_position" in js
    assert "recover_spread_position" in js
    assert "get_active_spread_positions" in js
    assert "get_spread_position_history" in js
