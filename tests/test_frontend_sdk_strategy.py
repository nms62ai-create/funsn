"""Front-end contract tests for the S (SDK Adaptive) strategy UI."""

from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_index_exposes_sdk_strategy_and_fields():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")

    assert 'name="strategy" value="S" id="stratS"' in html
    assert 'id="sdkPanel"' in html
    assert 'id="sdkPrewarmSeconds"' in html
    assert 'id="sdkEntryWindowMs"' in html
    assert 'id="sdkMaxHoldingMs"' in html
    assert 'id="sdkMinConfidence"' in html
    assert 'id="sdkFlowWindowMs"' in html
    assert 'id="sdkExtremaWindowMs"' in html
    assert 'id="sdkVpinMid"' in html
    assert 'id="sdkVpinHigh"' in html
    assert 'id="sdkZFloor"' in html
    assert 'id="sdkVelocityAggr"' in html
    assert 'id="sdkVelocityNorm"' in html
    assert 'id="sdkVelocityCons"' in html
    assert 'id="sdkExtremaGuardK"' in html
    assert 'id="sdkMode"' in html
    assert 'id="sdkRvScaling"' in html
    assert 'id="sdkFixedBucketSize"' in html


def test_trading_js_sends_sdk_payload():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "strategy === 'S'" in js
    assert "_getSdkPayload()" in js
    # Top-level knobs forwarded to the backend.
    for key in (
        "sdk_mode",
        "sdk_prewarm_seconds",
        "sdk_entry_window_ms",
        "sdk_max_holding_ms",
        "sdk_min_confidence",
        "sdk_flow_window_ms",
        "sdk_extrema_window_ms",
        "sdk_vpin_mid",
        "sdk_vpin_high",
        "sdk_z_floor",
        "sdk_velocity_threshold_aggr",
        "sdk_velocity_threshold_norm",
        "sdk_velocity_threshold_cons",
        "sdk_rv_scaling_enabled",
        "sdk_extrema_guard_k",
        "sdk_fixed_bucket_size",
    ):
        assert key in js, f"missing SDK field in trading.js: {key}"


def test_trading_js_toggles_sdk_panel_on_strategy_change():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")
    # The panel-toggle logic lives in _setLCPanelMode.
    assert "sdkPanel" in js
    assert "'S'" in js
