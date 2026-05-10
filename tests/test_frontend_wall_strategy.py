from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_index_exposes_wall_strategy_and_fields():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")

    assert 'name="strategy" value="W" id="stratW"' in html
    assert 'id="wallPanel"' in html
    assert 'id="wallBaselineSeconds"' in html
    assert 'id="wallEntryWindowMs"' in html
    assert 'id="wallMinBidMultiplier"' in html
    assert 'id="wallDangerWindowSeconds"' in html
    assert 'id="wallPositionTimeoutSeconds"' in html
    assert 'id="wallSdkMode"' in html
    assert '<option value="log_only" selected>Log only</option>' in html


def test_trading_js_sends_wall_payload():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "strategy === 'W'" in js
    assert "_getWallPayload()" in js
    assert "wall_baseline_seconds" in js
    assert "wall_entry_window_ms" in js
    assert "wall_min_bid_multiplier" in js
    assert "wall_sdk_mode" in js
    assert "'log_only'" in js


def test_trading_js_uses_atomic_create_and_start():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "auto_start: true" in js
    assert "TradingApi.start_task(taskId)" not in js
