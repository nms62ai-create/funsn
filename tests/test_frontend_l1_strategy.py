from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_index_exposes_l1_strategy_button_and_simple_lc_fields():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")
    css = (ROOT / "frontend" / "css" / "style.css").read_text(encoding="utf-8")

    assert 'name="strategy" value="L1" id="stratL1"' in html
    assert 'data-lc-advanced="true"' in html
    assert 'id="lcTestMode"' in html
    assert 'id="lcTestDropMultiple"' in html
    assert 'id="lcPlacementOffsetMs"' in html
    assert '.lc-panel.lc-simple [data-lc-advanced="true"]' in css


def test_trading_js_sends_fixed_l1_defaults():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "strategy === 'L1'" in js
    assert "_getL1Payload()" in js
    assert "lc_ladder_count: 3" in js
    assert "lc_ladder_weights: [0.2, 0.3, 0.5]" in js
    assert "lc_stop_loss_pct: 0.01" in js
    assert "lc_take_profit_factor: 0.8" in js
    assert "lc_profit_activation: 0.0" in js
    assert "lc_profit_lock: 0.0" in js
    assert "lc_zone_width_pct: 0.8" in js
    assert "lc_blackout_s: 1.0" in js
    assert "lc_history_source: 'all'" in js
    assert "lc_management_timeout_s: 3.0" in js

