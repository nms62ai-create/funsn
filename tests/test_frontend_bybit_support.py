from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_index_enables_bybit_trading_and_settings_fields():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")

    assert '<option value="bybit">Bybit</option>' in html
    assert 'id="bybitPublicKey"' in html
    assert 'id="bybitSecretKey"' in html
    assert 'id="btnSaveBybitKeys"' in html
    assert 'id="btnDeleteBybitKeys"' in html
    assert 'id="binanceKeyIndicator"' in html
    assert 'id="bybitKeyIndicator"' in html
    assert 'id="tradeFF"' in html
    assert 'id="tradeLeverage"' in html
    assert 'id="tradeQuantityMode"' in html


def test_trading_js_sends_manual_ff_percent():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "tradeFF" in js
    assert "ff_pct" in js


def test_trading_js_sends_quantity_mode():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "tradeQuantityMode" in js
    assert "quantity_mode" in js


def test_trading_js_renders_active_task_trade_metrics():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "notional_usdt" in js
    assert "formatTaskMetrics(task)" in js
    assert "ff_pct" in js
    assert "TP:" in js


def test_trading_js_labels_monitoring_as_waiting_for_warmup():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "MONITORING:" in js
    assert "WARMUP:" in js


def test_settings_js_mentions_bybit_key_handlers():
    js = (ROOT / "frontend" / "js" / "settings.js").read_text(encoding="utf-8")

    assert "bindApiKeyControls('bybit', 'Bybit')" in js
    assert "btnSave${capitalized}Keys" in js
    assert "exchange: exchange" in js
    assert "updateApiKeyStatus(" in js
    assert "hasCredentials ? 'configured' : 'missing'" in js
    assert "text.textContent = hasCredentials" in js


def test_trading_js_updates_lc_analysis_panel_from_trade_status():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "lc_analysis" in js
    assert "updateLCAnalysis" in js
    assert "formatLCFlushZone" in js
    assert "formatLCPrice" in js
    assert "heatmap_score" in js


def test_trading_js_ignores_stale_status_after_done():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert "completedTaskIds: new Set()" in js
    assert "this.completedTaskIds.add(data.task_id)" in js
    assert "this.completedTaskIds.has(data.task_id)" in js
    assert "return;" in js


def test_lc_test_drop_multiple_field_is_present_and_sent():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert 'id="lcTestDropMultiple"' in html
    assert "lc_test_drop_multiple" in js


def test_lc_placement_offset_field_is_present_and_sent():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")

    assert 'id="lcPlacementOffsetMs"' in html
    assert "lc_placement_offset_ms" in js
    assert "lcPlacementTiming" not in html


def test_lc_zone_width_label_and_quantity_input_layout_are_updated():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")
    css = (ROOT / "frontend" / "css" / "style.css").read_text(encoding="utf-8")

    assert "Добавочная глубина зоны" in html
    assert 'id="tradeQuantity"' in html
    assert 'class="form-input trade-quantity-input"' in html
    assert ".trade-quantity-input" in css
    assert ".quantity-mode-select" in css
