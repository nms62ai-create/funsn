from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_index_has_spread_scanner_tab_and_panel():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")

    assert '/vendor/echarts.min.js' in html
    assert 'data-tab="spread"' in html
    assert 'id="tabSpread"' in html
    assert 'data-tab="spreadhistory"' in html
    assert 'id="tabSpreadHistory"' in html
    assert 'id="panelSpread"' in html
    assert 'id="panelSpreadhistory"' in html
    assert 'id="spreadThresholdInput"' in html
    assert 'id="spreadResolutionSelect"' in html
    assert 'id="spreadRangeSelect"' in html
    assert 'id="btnSpreadJumpToNow"' in html
    assert 'id="btnSpreadTogglePrices"' in html
    assert 'id="btnSpreadToggleSpread"' in html
    assert 'id="btnSpreadToggleZScore"' in html
    assert 'id="btnSpreadToggleStdBands"' in html
    assert 'id="btnSpreadViewLive"' in html
    assert 'id="btnSpreadViewQualified"' in html
    assert "Устойчивый спред" in html
    assert 'id="spreadOpportunitiesList"' in html
    assert 'id="spreadChartContainer"' in html
    assert 'id="spreadDetailsCard"' in html
    assert 'id="spreadStatsGrid"' in html


def test_index_has_phase2_spread_toolbar_actions_and_trade_dock():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")

    assert 'id="btnSpreadStartScanning"' in html
    assert 'id="btnSpreadConnectWs"' in html
    assert "spread-workspace" in html
    assert 'id="spreadTradePanel"' in html
    assert 'id="spreadTradeSymbol"' in html
    assert 'id="spreadTradeConnectionBadge"' in html
    assert 'id="spreadTradeActivityBadge"' in html
    assert 'id="spreadTradeControlGrid"' in html
    assert 'id="spreadTradeWidgetGrid"' in html
    assert 'id="spreadTradeLog"' in html
    assert 'id="spreadTradeActionGrid"' in html
    assert 'id="btnSpreadTradeBuySpread"' in html
    assert 'id="btnSpreadTradeSellSpread"' in html
    assert 'id="btnSpreadTradeCloseAll"' in html


def test_index_has_spread_execution_form_active_position_and_history():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")

    assert 'id="spreadTradeNotional"' in html
    assert 'id="spreadTradeLeverage"' in html
    assert "Market entry uses live bid/ask quotes as a size reference for both legs." in html
    assert 'id="spreadTradeLongLimitPrice"' not in html
    assert 'id="spreadTradeShortLimitPrice"' not in html
    assert 'id="spreadActivePositionCard"' in html
    assert 'id="spreadActivePositionPnl"' in html
    assert 'id="btnSpreadClosePosition"' in html
    assert 'id="btnSpreadRecoverPosition"' in html
    assert 'id="spreadPositionHistory"' in html


def test_index_trade_dock_omits_direction_edge_mode_and_viewport_widgets():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")

    assert 'id="spreadTradeDirection"' not in html
    assert 'id="spreadTradeEdge"' not in html
    assert 'id="spreadTradeMode"' not in html
    assert 'id="spreadTradeViewport"' not in html
    assert "Direction" not in html
    assert "Current edge" not in html
    assert "Viewport" not in html


def test_app_js_initializes_spread_scanner_and_loads_tab():
    js = (ROOT / "frontend" / "js" / "app.js").read_text(encoding="utf-8")

    assert "SpreadScanner.init();" in js
    assert "SpreadHistory.init();" in js
    assert "case 'spread':" in js
    assert "SpreadScanner.load();" in js
    assert "case 'spreadhistory':" in js
    assert "SpreadHistory.load();" in js
    assert "if (WS.connected)" in js


def test_index_has_dedicated_spread_history_stats_and_table():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")

    assert 'id="spreadHistoryStats"' in html
    assert 'id="spreadHistoryStatTotal"' in html
    assert 'id="spreadHistoryStatClosed"' in html
    assert 'id="spreadHistoryStatError"' in html
    assert 'id="spreadHistoryStatPnl"' in html
    assert 'id="spreadHistoryTable"' in html
    assert 'id="spreadHistoryTableBody"' in html


def test_spread_history_js_wires_position_history_and_renders_stats():
    js = (ROOT / "frontend" / "js" / "spread-history.js").read_text(encoding="utf-8")

    assert "WS.on('spread_position_history'" in js
    assert "SpreadApi.get_spread_position_history(100)" in js
    assert "spreadHistoryTableBody" in js
    assert "spreadHistoryStatTotal" in js
    assert "spreadHistoryStatClosed" in js
    assert "spreadHistoryStatError" in js
    assert "spreadHistoryStatPnl" in js
    assert "entry_notional_usdt" in js
    assert "entry_spread_pct" in js
    assert "realized_pnl" in js
    assert "total_fees" in js
    assert "net_pnl" in js


def test_spread_scanner_js_requests_overview_history_and_details():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "get_spread_overview" in js
    assert "get_spread_chart" in js
    assert "get_spread_symbol_details" in js
    assert "set_spread_threshold" in js
    assert "spread_overview_update" in js
    assert "spread_chart_response" in js
    assert "spread_symbol_details" in js
    assert "live_items" in js
    assert "qualified_items" in js
    assert "display_spread_pct" in js
    assert "trade_action" in js
    assert "setInterval" in js
    assert "resolution" in js
    assert "rangeKey" in js
    assert "chartToggles" in js
    assert "tradeable_spread" in js
    assert "isChartLive" in js
    assert "oldestLoadedFrom" in js
    assert "from_ts" in js
    assert "loadOlderWindow" in js
    assert "attachChartEvents" in js
    assert "Jump to now" in js or "btnSpreadJumpToNow" in js
    assert "getChartSpreadMode" in js
    assert "this.spreadTradingUi.wsConnected ? 'tradeable' : 'raw'" in js
    assert "row.execLbSb != null ? Number(row.execLbSb) : NaN" in js
    assert "row.execLbySbn != null ? Number(row.execLbySbn) : NaN" in js


def test_spread_scanner_js_wires_phase2_toolbar_and_trade_dock_shell():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "btnSpreadStartScanning" in js
    assert "btnSpreadConnectWs" in js
    assert "start_spread_scanner" in js
    assert "stop_spread_scanner" in js
    assert "spreadTradeLog" in js
    assert "appendTradeLog" in js
    assert "renderTradePanel" in js
    assert "toggleSpreadScanning" in js
    assert "toggleSpreadWsConnection" in js
    assert "btnSpreadTradeBuySpread" in js
    assert "btnSpreadTradeSellSpread" in js
    assert "btnSpreadTradeCloseAll" in js
    assert "submitSpreadTradeIntent" in js
    assert "closeAllSpreadTrades" in js
    assert "connect_spread_ws" in js
    assert "disconnect_spread_ws" in js
    assert "spread_ws_connected" in js
    assert "spread_ws_disconnected" in js
    assert "spread_live_update" in js


def test_spread_scanner_js_tracks_spread_execution_state_and_history():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "spread_position_opened" in js
    assert "spread_position_update" in js
    assert "spread_position_closed" in js
    assert "spread_position_recovered" in js
    assert "active_spread_positions" in js
    assert "spread_position_history" in js
    assert "activePosition" in js
    assert "historyItems" in js
    assert "open_spread_position" in js
    assert "close_spread_position" in js
    assert "recover_spread_position" in js
    assert "get_active_spread_positions" in js
    assert "get_spread_position_history" in js
    assert "renderActivePosition" in js
    assert "renderPositionHistory" in js
    assert "spreadActivePositionCard" in js
    assert "spreadPositionHistory" in js
    assert "data?.status === 'CLOSE_FAILED' || data?.status === 'CLOSING'" in js


def test_spread_scanner_js_keeps_active_position_visible_while_close_is_pending():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "response?.data?.status === 'CLOSED' || response?.data?.status === 'ERROR'" in js
    assert "this.spreadTradingUi.activePosition = response?.data || null;" in js
    assert "Close requested for spread position ${response?.data?.id || ''} -> ${response?.data?.status || 'UNKNOWN'}." in js


def test_spread_scanner_js_logs_spread_execution_failures_to_trade_dock():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "Spread position open failed:" in js
    assert "Close request failed:" in js
    assert "Recovery request failed:" in js
    assert "Spread execution requires positive notional and leverage." in js


def test_spread_scanner_js_attaches_trace_metadata_to_open_and_close_requests():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")
    api_js = (ROOT / "frontend" / "js" / "api" / "spread-api.js").read_text(encoding="utf-8")
    data_js = (ROOT / "frontend" / "js" / "spread" / "spread-data.js").read_text(encoding="utf-8")

    assert "client_trace_id" in js
    assert "client_clicked_at_ms" in js
    assert "crypto.randomUUID" in js
    assert "Spread open click trace=" in js
    assert "Spread close click trace=" in js
    assert "close_spread_position(positionId, traceContext = {})" in api_js
    assert "return WS.request('close_spread_position', { position_id: positionId, ...traceContext });" in api_js
    assert "close_spread_position(positionId, traceContext = {})" in data_js
    assert "return SpreadApi.close_spread_position(positionId, traceContext);" in data_js


def test_spread_scanner_js_uses_market_entry_payload():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "entry_order_type: 'MARKET'" in js
    assert "Spread execution requires positive limit prices on both legs." not in js
    assert "spreadTradeLongLimitPrice" not in js
    assert "spreadTradeShortLimitPrice" not in js
    assert "Spread execution requires live reference prices on both legs." in js


def test_spread_scanner_js_tracks_live_ws_state_and_chart_tail_updates():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "liveConnectionState" in js
    assert "liveSpreadState" in js
    assert "applyLiveSpreadState" in js
    assert "appendLiveChartPoint" in js
    assert "spreadTradeConnectionBadge" in js
    assert "spreadTradeActivityBadge" in js
    assert "getSelectedLiveState" in js
    assert "ensureLiveExecutableChartView" in js
    assert "Seeded market snapshot loaded. Waiting for live orderbook streams." in js
    assert "Tradeable spread" in js


def test_spread_scanner_js_recomputes_active_position_pnl_from_live_quotes():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "_getActivePositionLivePnl" in js
    assert "_getLegLiveExitPrice" in js
    assert "liveState?.quotes?.[exchangeName]" in js
    assert "quote.bid" in js
    assert "quote.ask" in js
    assert "activePnl?.netPnl" in js
    assert "activePnl?.totalFees" in js


def test_spread_scanner_js_does_not_poll_reload_chart_while_live_ws_is_connected():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "!this.spreadTradingUi.wsConnected" in js
    assert "if (this.selectedSymbol && this.isChartLive && !this.spreadTradingUi.wsConnected)" in js


def test_spread_scanner_js_no_longer_updates_removed_trade_summary_fields():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "spreadTradeDirection" not in js
    assert "spreadTradeEdge" not in js
    assert "spreadTradeMode" not in js
    assert "spreadTradeViewport" not in js
    assert "liveEdge" not in js


def test_spread_scanner_js_preserves_details_and_supports_older_window_merge():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "latestDetails" in js
    assert "mergeOlder === true" in js
    assert "this.latestDetails = response.data" in js
    assert "this.mergeChartPayload(data)" in js
    assert "calculateMergedChartStats" in js
    assert "this.chartPayload = mergeOlder ? this.mergeChartPayload(data) : this.calculateMergedChartStats(data);" in js


def test_spread_scanner_js_does_not_reset_manual_selection_on_overview_refresh():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "if (!this.selectedSymbol && items.length)" in js


def test_spread_scanner_js_connects_live_ws_before_loading_symbol_details_and_chart():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    select_symbol_start = js.index("async selectSymbol(symbol) {")
    connect_index = js.index("await this.toggleSpreadWsConnection({ forceConnect: true });", select_symbol_start)
    details_index = js.index("await this.loadDetails(symbol);", select_symbol_start)
    chart_index = js.index("await this.loadChart(symbol);", select_symbol_start)

    assert connect_index < details_index
    assert connect_index < chart_index


def test_spread_scanner_js_syncs_toolbar_state_with_chart_visibility():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "syncToggleButtons" in js
    assert "onSeriesVisibilityChange" in js
    assert "this.chartToggles = {" in js
    assert "btnSpreadToggleSpread" in js
    assert "btnSpreadToggleRaw" not in js
    assert "btnSpreadToggleExec" not in js


def test_spread_scanner_js_renders_backend_analytics_in_details():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "spread-stat-card" in js
    assert "spreadStatsGrid" in js
    assert "Current z-score" in js
    assert "Period min" in js
    assert "Period max" in js
    assert "Avg threshold conv." in js
    assert "Avg near-zero conv." in js
    assert "liveState.raw_spread_pct" in js
    assert "liveState.display_spread_pct" in js
    assert "Tradeable spread" in js
    assert "chartStats.latest_raw_spread_pct" in js
    assert "chartStats.latest_tradeable_spread_pct" in js
    assert "latest_display_spread_pct" in js
    assert "period_min_display_spread_pct" in js
    assert "period_max_display_spread_pct" in js


def test_spread_scanner_js_has_live_and_qualified_empty_states():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "No live spreads yet" in js
    assert "No stable spreads yet" in js


def test_spread_chart_js_renders_svg_chart():
    js = (ROOT / "frontend" / "js" / "spread-chart.js").read_text(encoding="utf-8")

    assert "echarts" in js
    assert "setOption" in js
    assert "dataZoom" in js
    assert "axisPointer" in js
    assert "markLine" in js
    assert "type: 'bar'" in js or 'type: "bar"' in js
    assert ".on('datazoom'" in js or '.on("datazoom"' in js
    assert ".on('legendselectchanged'" in js or '.on("legendselectchanged"' in js
    assert "setSeriesVisibility" in js
    assert "setLiveState" in js
    assert "zoomState" in js
    assert "_selectionToVisibility" in js
    assert "syncVisibilityFromChart" in js
    assert "skipNextChartVisibilitySync" in js
    assert "acceptNextViewportAsLive" in js
    assert "startValue" in js
    assert "endValue" in js
    assert "syncViewportFromChart" in js
    assert "spreadChartContainer" in js
    assert "appendLivePoint" in js
    assert "tooltipLocked" in js
    assert "pendingLivePayload" in js
    assert "flushPendingLiveRender" in js
    assert ".on('showTip'" in js or '.on("showTip"' in js
    assert ".on('hideTip'" in js or '.on("hideTip"' in js
    assert ".on('globalout'" in js or '.on("globalout"' in js
    assert "midPriceFromQuote" in js
    assert "name: 'Spread'" in js
    assert "data: spreadSeries.display || []" in js
    assert "selected.Spread" in js
    assert "Exec LB/SB" not in js
    assert "Exec LBy/SBn" not in js


def test_spread_chart_js_has_empty_history_and_non_chartable_states():
    js = (ROOT / "frontend" / "js" / "spread-chart.js").read_text(encoding="utf-8")

    assert "No chart data yet" in js
    assert "Failed to load chart" in js


def test_style_css_contains_spread_layout_classes():
    css = (ROOT / "frontend" / "css" / "style.css").read_text(encoding="utf-8")

    assert ".spread-layout" in css
    assert ".spread-workspace" in css
    assert "grid-template-columns: 248px minmax(0, 1fr) 400px;" in css
    assert ".spread-main-column" in css
    assert ".spread-list-panel" in css
    assert ".spread-chart-panel" in css
    assert ".spread-details-panel" in css
    assert ".spread-trade-panel" in css
    assert ".spread-trade-log" in css
    assert ".spread-trade-action-buy" in css
    assert ".spread-trade-action-sell" in css
    assert ".spread-trade-action-close-all" in css
    assert ".spread-opportunity" in css
    assert ".spread-chart-toolbar" in css
    assert ".spread-chart-status" in css
    assert ".spread-toggle-group" in css
    assert ".spread-stats-grid" in css
    assert ".spread-stat-card" in css
    assert ".spread-position-card" in css
    assert ".spread-position-history" in css


def test_style_css_has_intermediate_spread_breakpoints_before_mobile_stack():
    css = (ROOT / "frontend" / "css" / "style.css").read_text(encoding="utf-8")

    assert "@media (max-width: 1400px)" in css
    assert "@media (max-width: 1180px)" in css
