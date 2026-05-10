const SpreadScanner = {
    api: SpreadApi,
    apiReady: typeof SpreadApi.get_spread_overview === 'function',
    tradeLogElementId: 'spreadTradeLog',
    qualifiedItems: [],
    liveItems: [],
    selectedSymbol: '',
    resolution: '5m',
    rangeKey: '1d',
    viewMode: 'live',
    isChartLive: true,
    oldestLoadedFrom: null,
    latestLoadedTo: null,
    chartPayload: null,
    latestDetails: null,
    loadingOlderWindow: false,
    chartToggles: {
        prices: true,
        spread: true,
        zScore: false,
        stdBands: true,
    },
    overviewRefreshMs: 10000,
    refreshTimer: null,
    spreadTradingUi: {
        scanning: false,
        wsConnected: false,
        liveConnectionState: 'Disconnected',
        liveSpreadState: null,
        activePosition: null,
        historyItems: [],
        logs: [],
    },
    liveExecViewPinned: false,

    init() {
        WS.on('init', (data) => {
            if (data.spread) {
                this.consumeOverviewPayload(data.spread);
                const thresholdInput = document.getElementById('spreadThresholdInput');
                if (thresholdInput && Number.isFinite(data.spread.threshold_pct)) {
                    thresholdInput.value = Number(data.spread.threshold_pct).toFixed(1);
                }
            }
        });

        WS.on('spread_overview_update', (data) => {
            this.consumeOverviewPayload(data);
        });

        WS.on('spread_chart_response', (data) => {
            this.renderChart(data);
        });

        WS.on('spread_symbol_details', (data) => {
            this.renderDetails(data);
        });

        WS.on('spread_settings', (data) => {
            this.applySettings(data);
        });

        WS.on('spread_ws_connected', (data) => {
            this.applyLiveSpreadState(data);
            this.appendTradeLog(`Spread trading WS connected for ${data.canonical_symbol || 'selected symbol'}.`);
        });

        WS.on('spread_ws_disconnected', (data) => {
            this.applyLiveSpreadState(data);
            this.appendTradeLog('Spread trading WS disconnected.');
        });

        WS.on('spread_live_update', (data) => {
            this.applyLiveSpreadState(data);
        });

        WS.on('spread_position_opened', (data) => {
            this.spreadTradingUi.activePosition = data;
            this.appendTradeLog(`Spread position opened: ${data.canonical_symbol || data.id}.`);
            this.renderTradePanel();
        });

        WS.on('spread_position_update', (data) => {
            this.spreadTradingUi.activePosition = data;
            this.renderTradePanel();
        });

        WS.on('spread_position_closed', (data) => {
            if (data?.status === 'CLOSE_FAILED' || data?.status === 'CLOSING') {
                this.spreadTradingUi.activePosition = data;
                const actionLabel = data?.status === 'CLOSING' ? 'close pending' : 'needs recovery';
                this.appendTradeLog(`Spread position ${actionLabel}: ${data.canonical_symbol || data.id}.`);
            } else {
                this.spreadTradingUi.activePosition = null;
                this.spreadTradingUi.historyItems = [data, ...this.spreadTradingUi.historyItems].slice(0, 20);
                this.appendTradeLog(`Spread position closed: ${data.canonical_symbol || data.id}.`);
            }
            this.renderTradePanel();
        });

        WS.on('spread_position_recovered', (data) => {
            this.spreadTradingUi.activePosition = data?.status === 'CLOSE_FAILED' ? data : null;
            if (data?.status === 'CLOSED') {
                this.spreadTradingUi.historyItems = [data, ...this.spreadTradingUi.historyItems.filter((item) => item?.id !== data?.id)].slice(0, 20);
            }
            this.appendTradeLog(`Spread recovery update: ${data.canonical_symbol || data.id} -> ${data.status}.`);
            this.renderTradePanel();
        });

        WS.on('active_spread_positions', (data) => {
            this.spreadTradingUi.activePosition = data?.items?.[0] || null;
            this.renderTradePanel();
        });

        WS.on('spread_position_history', (data) => {
            this.spreadTradingUi.historyItems = data?.items || [];
            this.renderTradePanel();
        });

        document.getElementById('btnApplySpreadThreshold')?.addEventListener('click', async () => {
            const input = document.getElementById('spreadThresholdInput');
            const value = input ? parseFloat(input.value) : NaN;
            if (!Number.isNaN(value)) {
                await SpreadData.set_spread_threshold(value);
                await this.loadOverview();
            }
        });

        document.getElementById('btnRefreshSpreadOverview')?.addEventListener('click', () => {
            this.load();
        });

        document.getElementById('btnSpreadViewLive')?.addEventListener('click', async () => {
            this.viewMode = 'live';
            this.renderOverview();
            await this.ensureSelection();
        });

        document.getElementById('btnSpreadViewQualified')?.addEventListener('click', async () => {
            this.viewMode = 'qualified';
            this.renderOverview();
            await this.ensureSelection();
        });

        document.getElementById('spreadResolutionSelect')?.addEventListener('change', async (event) => {
            this.resolution = event.target.value;
            this.resetChartWindowState();
            if (this.selectedSymbol) {
                await this.loadDetails(this.selectedSymbol);
                await this.loadChart(this.selectedSymbol);
            }
        });

        document.getElementById('spreadRangeSelect')?.addEventListener('change', async (event) => {
            this.rangeKey = event.target.value;
            this.resetChartWindowState();
            if (this.selectedSymbol) {
                await this.loadChart(this.selectedSymbol);
            }
        });

        document.getElementById('btnSpreadJumpToNow')?.addEventListener('click', () => {
            this.isChartLive = true;
            SpreadChart.setLiveState(true);
            SpreadChart.jumpToNow?.();
            this.updateChartStatus();
        });

        document.getElementById('btnSpreadStartScanning')?.addEventListener('click', async () => {
            await this.toggleSpreadScanning();
        });

        document.getElementById('btnSpreadConnectWs')?.addEventListener('click', async () => {
            await this.toggleSpreadWsConnection();
        });

        document.getElementById('btnSpreadTradeStartScanning')?.addEventListener('click', async () => {
            await this.toggleSpreadScanning();
        });

        document.getElementById('btnSpreadTradeConnectWs')?.addEventListener('click', async () => {
            await this.toggleSpreadWsConnection();
        });

        document.getElementById('btnSpreadTradePreviewOrder')?.addEventListener('click', () => {
            this.previewSpreadTrade();
        });

        document.getElementById('btnSpreadTradeClearLog')?.addEventListener('click', () => {
            this.clearTradeLog();
        });

        document.getElementById('btnSpreadTradeBuySpread')?.addEventListener('click', async () => {
            await this.submitSpreadTradeIntent('BUY_SPREAD');
        });

        document.getElementById('btnSpreadTradeSellSpread')?.addEventListener('click', async () => {
            await this.submitSpreadTradeIntent('SELL_SPREAD');
        });

        document.getElementById('btnSpreadTradeCloseAll')?.addEventListener('click', async () => {
            await this.closeAllSpreadTrades();
        });

        document.getElementById('btnSpreadClosePosition')?.addEventListener('click', async () => {
            await this.closeAllSpreadTrades();
        });

        document.getElementById('btnSpreadRecoverPosition')?.addEventListener('click', async () => {
            await this.recoverSpreadPosition();
        });

        this.bindToggleButton('btnSpreadTogglePrices', 'prices');
        this.bindToggleButton('btnSpreadToggleSpread', 'spread');
        this.bindToggleButton('btnSpreadToggleZScore', 'zScore');
        this.bindToggleButton('btnSpreadToggleStdBands', 'stdBands');
        this.syncToggleButtons();
        this.attachChartEvents();
        this.renderTradePanel();
        this.startAutoRefresh();
    },

    attachChartEvents() {
        SpreadChart.setCallbacks({
            onViewportChange: ({ isLive }) => {
                this.isChartLive = Boolean(isLive);
                SpreadChart.setLiveState(this.isChartLive);
                this.updateChartStatus();
                this.renderTradePanel();
            },
            onSeriesVisibilityChange: (visibility) => {
                this.chartToggles = {
                    ...this.chartToggles,
                    ...visibility,
                };
                this.syncToggleButtons();
            },
            onOlderWindowNeeded: () => {
                this.loadOlderWindow();
            },
        });
    },

    syncToggleButtons() {
        SpreadView.syncToggleButtons(this.chartToggles);
    },

    bindToggleButton(buttonId, toggleKey) {
        document.getElementById(buttonId)?.addEventListener('click', () => {
            this.chartToggles[toggleKey] = !this.chartToggles[toggleKey];
            this.syncToggleButtons();
            SpreadChart.setSeriesVisibility(this.chartToggles);
        });
    },

    resetChartWindowState() {
        SpreadState.resetChartWindowState(this);
    },

    startAutoRefresh() {
        if (this.refreshTimer) {
            clearInterval(this.refreshTimer);
        }
        this.refreshTimer = setInterval(() => {
            const panel = document.getElementById('panelSpread');
            if (panel && panel.classList.contains('active')) {
                this.loadOverview();
                if (this.selectedSymbol && this.isChartLive && !this.spreadTradingUi.wsConnected) {
                    this.loadChart(this.selectedSymbol);
                }
            }
        }, this.overviewRefreshMs);
    },

    consumeOverviewPayload(data) {
        this.qualifiedItems = data.qualified_items || data.items || [];
        this.liveItems = data.live_items || [];
        this.spreadTradingUi.scanning = Boolean(data.scanner_started);
        if (data.live_ws) {
            this.applyLiveSpreadState(data.live_ws, { logUpdate: false, skipChartUpdate: true });
        }
        this.renderOverview();
        this.renderTradePanel();
        this.ensureSelection();
    },

    getDisplayedItems() {
        return this.viewMode === 'qualified' ? this.qualifiedItems : this.liveItems;
    },

    async ensureSelection() {
        const items = this.getDisplayedItems();
        if (!this.selectedSymbol && items.length) {
            await this.selectSymbol(items[0].canonical_symbol);
            return;
        }
        if (!items.length) {
            return;
        }
    },

    async load() {
        await this.loadOverview();
        const settingsResponse = await SpreadData.get_spread_settings();
        this.applySettings(settingsResponse.data);
        await this.loadExecutionState();
        if (this.selectedSymbol) {
            await this.loadDetails(this.selectedSymbol);
            await this.loadChart(this.selectedSymbol);
        }
    },

    async loadExecutionState() {
        const [activeResponse, historyResponse] = await Promise.all([
            SpreadData.get_active_spread_positions(),
            SpreadData.get_spread_position_history(20),
        ]);
        this.spreadTradingUi.activePosition = activeResponse?.data?.items?.[0] || null;
        this.spreadTradingUi.historyItems = historyResponse?.data?.items || [];
        this.renderTradePanel();
    },

    async loadOverview() {
        const response = await SpreadData.get_spread_overview();
        this.consumeOverviewPayload(response.data);
    },

    async selectSymbol(symbol) {
        const shouldReconnectWs = this.spreadTradingUi.wsConnected && this.selectedSymbol && this.selectedSymbol !== symbol;
        this.selectedSymbol = symbol;
        this.resetChartWindowState();
        this.renderOverview();
        this.appendTradeLog(`Pinned ${symbol} into spread trading workspace.`);
        this.renderTradePanel();
        if (shouldReconnectWs) {
            await this.toggleSpreadWsConnection({ forceConnect: true });
        }
        await this.loadDetails(symbol);
        await this.loadChart(symbol);
    },

    async loadChart(symbol, extraWindow = {}) {
        const response = await SpreadData.get_spread_chart({
            canonical_symbol: symbol,
            resolution: this.resolution,
            range: this.rangeKey,
            ...extraWindow,
        });
        this.renderChart(response.data, extraWindow.mergeOlder === true);
    },

    async loadOlderWindow() {
        if (this.loadingOlderWindow || !this.selectedSymbol || !this.oldestLoadedFrom) {
            return;
        }
        this.loadingOlderWindow = true;
        try {
            const oldestFrom = new Date(this.oldestLoadedFrom);
            const latestTo = this.latestLoadedTo ? new Date(this.latestLoadedTo) : new Date();
            const deltaMs = Math.max(latestTo.getTime() - oldestFrom.getTime(), 60 * 60 * 1000);
            const nextFrom = new Date(oldestFrom.getTime() - deltaMs);
            await this.loadChart(this.selectedSymbol, {
                from_ts: nextFrom.toISOString(),
                to_ts: oldestFrom.toISOString(),
                mergeOlder: true,
            });
        } finally {
            this.loadingOlderWindow = false;
        }
    },

    async loadDetails(symbol) {
        const response = await SpreadData.get_spread_symbol_details({
            canonical_symbol: symbol,
            timeframe: this.resolution,
        });
        this.latestDetails = response.data;
        this.renderDetails(response.data);
    },

    mergeSeriesPoints(current = [], incoming = []) {
        const seen = new Map();
        [...incoming, ...current].forEach((point) => {
            if (!Array.isArray(point) || point.length < 2) {
                return;
            }
            seen.set(point[0], point);
        });
        return Array.from(seen.values()).sort((left, right) => String(left[0]).localeCompare(String(right[0])));
    },

    buildConstantSeriesFromRaw(rawSeries, value) {
        return rawSeries.map(([timestamp]) => [timestamp, value]);
    },

    buildTradeableSpreadSeries(merged) {
        const execLbSbSeries = merged.series?.spread?.exec_lb_sb || [];
        const execLbySbnSeries = merged.series?.spread?.exec_lby_sbn || [];
        const byTimestamp = new Map();

        execLbSbSeries.forEach(([timestamp, value]) => {
            if (!byTimestamp.has(timestamp)) {
                byTimestamp.set(timestamp, {});
            }
            byTimestamp.get(timestamp).execLbSb = value != null ? Number(value) : NaN;
        });
        execLbySbnSeries.forEach(([timestamp, value]) => {
            if (!byTimestamp.has(timestamp)) {
                byTimestamp.set(timestamp, {});
            }
            byTimestamp.get(timestamp).execLbySbn = value != null ? Number(value) : NaN;
        });

        return Array.from(byTimestamp.entries())
            .sort(([left], [right]) => String(left).localeCompare(String(right)))
            .map(([timestamp, row]) => {
                const execLbSb = row.execLbSb != null ? Number(row.execLbSb) : NaN;
                const execLbySbn = row.execLbySbn != null ? Number(row.execLbySbn) : NaN;
                if (Number.isFinite(execLbSb) && Number.isFinite(execLbySbn)) {
                    return [timestamp, execLbSb >= execLbySbn ? execLbSb : -execLbySbn];
                }
                if (Number.isFinite(execLbSb)) {
                    return [timestamp, execLbSb];
                }
                if (Number.isFinite(execLbySbn)) {
                    return [timestamp, -execLbySbn];
                }
                return null;
            })
            .filter(Boolean);
    },

    getChartSpreadMode() {
        return this.spreadTradingUi.wsConnected ? 'tradeable' : 'raw';
    },

    getDisplaySpreadLabel() {
        return this.getChartSpreadMode() === 'tradeable' ? 'Tradeable spread' : 'Raw spread';
    },

    calculateMergedChartStats(merged) {
        const rawSeries = merged.series?.spread?.raw || [];
        const tradeableSeries = this.buildTradeableSpreadSeries(merged);
        merged.series.spread.tradeable_spread = tradeableSeries;
        const displayMode = this.getChartSpreadMode();
        const displaySeries = displayMode === 'tradeable' ? tradeableSeries : rawSeries;
        merged.series.spread.display = displaySeries;
        const displayValues = displaySeries
            .map((point) => Number(point?.[1]))
            .filter((value) => Number.isFinite(value));

        if (!displayValues.length) {
            merged.stats = {
                sample_count: 0,
                display_spread_mode: displayMode,
                latest_raw_spread_pct: rawSeries.at(-1)?.[1] ?? null,
                latest_tradeable_spread_pct: tradeableSeries.at(-1)?.[1] ?? null,
                latest_display_spread_pct: null,
                period_min_display_spread_pct: null,
                period_max_display_spread_pct: null,
            };
            merged.series.spread.z_score = [];
            merged.series.spread.std_bands = {
                pos_1: [],
                neg_1: [],
                pos_2: [],
                neg_2: [],
            };
            return merged;
        }

        const average = displayValues.reduce((sum, value) => sum + value, 0) / displayValues.length;
        const variance = displayValues.reduce((sum, value) => sum + ((value - average) ** 2), 0) / displayValues.length;
        const stdDev = Math.sqrt(variance);
        const zScoreSeries = displaySeries.map(([timestamp, value]) => [
            timestamp,
            stdDev === 0 ? 0 : (Number(value) - average) / stdDev,
        ]);

        merged.series.spread.z_score = zScoreSeries;
        merged.series.spread.std_bands = {
            pos_1: this.buildConstantSeriesFromRaw(displaySeries, average + stdDev),
            neg_1: this.buildConstantSeriesFromRaw(displaySeries, average - stdDev),
            pos_2: this.buildConstantSeriesFromRaw(displaySeries, average + (stdDev * 2)),
            neg_2: this.buildConstantSeriesFromRaw(displaySeries, average - (stdDev * 2)),
        };
        merged.stats = {
            sample_count: displayValues.length,
            display_spread_mode: displayMode,
            average_tradeable_spread_pct: average,
            std_dev_tradeable_spread_pct: stdDev,
            latest_raw_spread_pct: rawSeries.at(-1)?.[1] ?? null,
            latest_tradeable_spread_pct: tradeableSeries.at(-1)?.[1] ?? null,
            latest_display_spread_pct: displaySeries.at(-1)?.[1] ?? null,
            latest_z_score: zScoreSeries.at(-1)?.[1] ?? null,
            period_min_tradeable_spread_pct: Math.min(...tradeableSeries.map((point) => Number(point?.[1])).filter((value) => Number.isFinite(value))),
            period_max_tradeable_spread_pct: Math.max(...tradeableSeries.map((point) => Number(point?.[1])).filter((value) => Number.isFinite(value))),
            period_min_display_spread_pct: Math.min(...displayValues),
            period_max_display_spread_pct: Math.max(...displayValues),
        };
        return merged;
    },

    mergeChartPayload(olderPayload) {
        if (!this.chartPayload) {
            return olderPayload;
        }
        const merged = structuredClone ? structuredClone(this.chartPayload) : JSON.parse(JSON.stringify(this.chartPayload));
        merged.window.from_ts = olderPayload.window?.from_ts || merged.window.from_ts;
        merged.window.source = this.chartPayload.window?.source === 'cache' && olderPayload.window?.source === 'cache'
            ? 'cache'
            : 'mixed';

        merged.series.prices.binance = this.mergeSeriesPoints(
            this.chartPayload.series?.prices?.binance || [],
            olderPayload.series?.prices?.binance || [],
        );
        merged.series.prices.bybit = this.mergeSeriesPoints(
            this.chartPayload.series?.prices?.bybit || [],
            olderPayload.series?.prices?.bybit || [],
        );
        merged.series.spread.raw = this.mergeSeriesPoints(
            this.chartPayload.series?.spread?.raw || [],
            olderPayload.series?.spread?.raw || [],
        );
        merged.series.spread.exec_lb_sb = this.mergeSeriesPoints(
            this.chartPayload.series?.spread?.exec_lb_sb || [],
            olderPayload.series?.spread?.exec_lb_sb || [],
        );
        merged.series.spread.exec_lby_sbn = this.mergeSeriesPoints(
            this.chartPayload.series?.spread?.exec_lby_sbn || [],
            olderPayload.series?.spread?.exec_lby_sbn || [],
        );
        merged.series.spread.tradeable_spread = this.mergeSeriesPoints(
            this.chartPayload.series?.spread?.tradeable_spread || [],
            olderPayload.series?.spread?.tradeable_spread || [],
        );
        merged.series.spread.z_score = this.mergeSeriesPoints(
            this.chartPayload.series?.spread?.z_score || [],
            olderPayload.series?.spread?.z_score || [],
        );
        ['pos_1', 'neg_1', 'pos_2', 'neg_2'].forEach((key) => {
            merged.series.spread.std_bands[key] = this.mergeSeriesPoints(
                this.chartPayload.series?.spread?.std_bands?.[key] || [],
                olderPayload.series?.spread?.std_bands?.[key] || [],
            );
        });
        return this.calculateMergedChartStats(merged);
    },

    renderOverview() {
        const list = document.getElementById('spreadOpportunitiesList');
        const count = document.getElementById('spreadCount');
        const liveBtn = document.getElementById('btnSpreadViewLive');
        const qualifiedBtn = document.getElementById('btnSpreadViewQualified');
        if (!list) {
            return;
        }

        const items = this.getDisplayedItems();
        const modeLabel = this.viewMode === 'qualified' ? 'stable' : 'live';
        if (count) {
            count.textContent = `${items.length} ${modeLabel} / ${this.qualifiedItems.length} stable / ${this.liveItems.length} live`;
        }

        liveBtn?.classList.toggle('active', this.viewMode === 'live');
        qualifiedBtn?.classList.toggle('active', this.viewMode === 'qualified');

        if (!items.length) {
            const emptyText = this.viewMode === 'qualified' ? 'No stable spreads yet' : 'No live spreads yet';
            list.innerHTML = `<div class="empty-state" style="padding: 20px;"><span>${emptyText}</span></div>`;
            return;
        }

        list.innerHTML = items.map((item) => {
            const activeClass = item.canonical_symbol === this.selectedSymbol ? ' active' : '';
            const statusClass = item.is_qualified ? ' qualified' : (item.is_above_threshold ? ' threshold' : '');
            const statusLabel = item.is_qualified ? 'Устойчивый спред' : (item.is_above_threshold ? 'Tracking' : 'Live');
            const metricValue = Number(item.display_spread_pct ?? 0);
            const metricClass = metricValue < 0 ? ' negative' : ' positive';
            return `<button class="spread-opportunity${activeClass}" data-symbol="${item.canonical_symbol}" data-trade-action="${item.trade_action || ''}">
                <span class="spread-opportunity-symbol">${item.canonical_symbol}</span>
                <span class="spread-opportunity-metric${metricClass}">${this.formatSignedPercent(item.display_spread_pct)}</span>
                <span class="spread-opportunity-age">${item.duration_seconds || 0}s</span>
                <span class="spread-opportunity-status${statusClass}">${statusLabel}</span>
            </button>`;
        }).join('');

        list.querySelectorAll('.spread-opportunity').forEach((node) => {
            node.addEventListener('click', () => {
                this.selectSymbol(node.dataset.symbol);
            });
        });
    },

    renderDetails(data) {
        const card = document.getElementById('spreadDetailsCard');
        const statsGrid = document.getElementById('spreadStatsGrid');
        if (!card || !statsGrid) {
            return;
        }
        const analytics = data.analytics || {};
        const chartStats = this.chartPayload?.stats || {};
        const liveState = this.getSelectedLiveState();
        const spreadLabel = this.getDisplaySpreadLabel();
        const rawSpread = liveState
            ? liveState.raw_spread_pct
            : (data.raw_spread_pct ?? chartStats.latest_raw_spread_pct);
        const tradeableSpread = liveState
            ? liveState.display_spread_pct
            : (chartStats.latest_display_spread_pct ?? chartStats.latest_tradeable_spread_pct);

        statsGrid.innerHTML = `
            <div class="spread-stat-card"><span class="spread-stat-label">Current raw spread</span><strong class="spread-stat-value">${this.formatPercent(rawSpread)}</strong></div>
            <div class="spread-stat-card"><span class="spread-stat-label">${spreadLabel}</span><strong class="spread-stat-value">${this.formatSignedPercent(tradeableSpread)}</strong></div>
            <div class="spread-stat-card"><span class="spread-stat-label">Current z-score</span><strong class="spread-stat-value">${this.formatSignedNumber(chartStats.latest_z_score ?? analytics.z_score)}</strong></div>
        `;

        card.innerHTML = `
            <div class="spread-detail-row"><span>Symbol</span><strong>${data.canonical_symbol || '-'}</strong></div>
            <div class="spread-detail-row"><span>Binance funding</span><strong>${this.formatPercent(data.binance_funding)}</strong></div>
            <div class="spread-detail-row"><span>Bybit funding</span><strong>${this.formatPercent(data.bybit_funding)}</strong></div>
            <div class="spread-detail-row"><span>Period min</span><strong>${this.formatSignedPercent(chartStats.period_min_display_spread_pct)}</strong></div>
            <div class="spread-detail-row"><span>Period max</span><strong>${this.formatSignedPercent(chartStats.period_max_display_spread_pct)}</strong></div>
            <div class="spread-detail-row"><span>Avg threshold conv.</span><strong>${this.formatSeconds(analytics.average_threshold_convergence_seconds)}</strong></div>
            <div class="spread-detail-row"><span>Avg near-zero conv.</span><strong>${this.formatSeconds(analytics.average_near_zero_convergence_seconds)}</strong></div>
        `;
        this.renderTradePanel();
    },

    formatPercent(value) {
        return Number.isFinite(Number(value)) ? `${Number(value).toFixed(3)}%` : '-';
    },

    formatSignedPercent(value) {
        if (!Number.isFinite(Number(value))) {
            return '-';
        }
        const numeric = Number(value);
        return `${numeric > 0 ? '+' : ''}${numeric.toFixed(3)}%`;
    },

    formatSignedNumber(value) {
        if (!Number.isFinite(Number(value))) {
            return '-';
        }
        return Number(value).toFixed(2);
    },

    formatSeconds(value) {
        return Number.isFinite(Number(value)) ? `${Math.round(Number(value))}s` : '-';
    },

    renderChart(data, mergeOlder = false) {
        this.chartPayload = mergeOlder ? this.mergeChartPayload(data) : this.calculateMergedChartStats(data);
        this.oldestLoadedFrom = this.chartPayload?.window?.from_ts || null;
        this.latestLoadedTo = this.chartPayload?.window?.to_ts || null;
        SpreadChartController.render(this);
        const title = document.getElementById('spreadChartTitle');
        if (title) {
            title.textContent = `${this.chartPayload?.canonical_symbol || 'Spread'} History`;
        }
        this.updateChartStatus();
        this.renderTradePanel();
        if (this.latestDetails && this.latestDetails.canonical_symbol === this.selectedSymbol) {
            this.renderDetails(this.latestDetails);
        } else if (this.selectedSymbol) {
            this.renderDetails({
                canonical_symbol: this.selectedSymbol,
                analytics: {},
            });
        }
    },

    updateChartStatus() {
        const status = document.getElementById('spreadChartStatus');
        if (status) {
            status.textContent = this.isChartLive ? 'Live' : 'Paused';
            status.classList.toggle('live', this.isChartLive);
            status.classList.toggle('paused', !this.isChartLive);
        }
    },

    applySettings(data) {
        const thresholdInput = document.getElementById('spreadThresholdInput');
        if (thresholdInput && Number.isFinite(data.threshold_pct)) {
            thresholdInput.value = Number(data.threshold_pct).toFixed(1);
        }
        this.spreadTradingUi.scanning = Boolean(data.scanner_started);
        this.renderTradePanel();
    },

    async toggleSpreadScanning() {
        if (this.spreadTradingUi.scanning) {
            const response = await SpreadData.stop_spread_scanner();
            this.consumeOverviewPayload(response.data);
            this.appendTradeLog('Spread scanner paused.');
            return;
        }
        const response = await SpreadData.start_spread_scanner();
        this.consumeOverviewPayload(response.data);
        this.appendTradeLog(`Spread scanner started for ${this.selectedSymbol || 'selected opportunity set'}.`);
        this.renderTradePanel();
    },

    async toggleSpreadWsConnection(options = {}) {
        const { forceConnect = false } = options;
        if (!this.selectedSymbol) {
            this.appendTradeLog('Select a spread symbol before connecting WS.');
            return;
        }
        if (!forceConnect && this.spreadTradingUi.wsConnected) {
            const response = await SpreadData.disconnect_spread_ws();
            this.applyLiveSpreadState(response.data);
            return;
        }
        this.spreadTradingUi.liveConnectionState = 'Connecting';
        this.renderTradePanel();
        const response = await SpreadData.connect_spread_ws(this.selectedSymbol);
        this.applyLiveSpreadState(response.data);
    },

    previewSpreadTrade() {
        const preview = this.buildSpreadExecutionPayload('SELL_SPREAD', { dryRun: true });
        if (!preview) {
            this.appendTradeLog('Select a spread symbol before preview.');
            return;
        }
        this.appendTradeLog(`Preview market spread trade for ${preview.canonical_symbol}: long ${preview.legs.long_exchange} / short ${preview.legs.short_exchange}.`);
        this.renderTradePanel();
    },

    _formatSpreadExecutionError(error, fallbackMessage) {
        const message = error?.message || error?.data?.message || error?.toString?.() || '';
        return message ? `${fallbackMessage} ${message}` : fallbackMessage;
    },

    _buildSpreadTraceContext(prefix = 'spread') {
        const clickedAtMs = Date.now();
        const randomPart = typeof crypto?.randomUUID === 'function'
            ? crypto.randomUUID()
            : `${Math.random().toString(16).slice(2)}${clickedAtMs}`;
        return {
            client_trace_id: `${prefix}-${randomPart}`,
            client_clicked_at_ms: clickedAtMs,
        };
    },

    async submitSpreadTradeIntent(intent) {
        const traceContext = this._buildSpreadTraceContext('spread-open');
        const payload = this.buildSpreadExecutionPayload(intent, { traceContext });
        if (!payload) {
            this.appendTradeLog('Select a spread symbol before opening a spread position.');
            return;
        }
        this.appendTradeLog(`Spread open click trace=${traceContext.client_trace_id} intent=${intent} symbol=${payload.canonical_symbol} at=${traceContext.client_clicked_at_ms}.`);
        try {
            const response = await SpreadData.open_spread_position(payload);
            this.spreadTradingUi.activePosition = response?.data || null;
            await this.loadExecutionState();
            this.renderTradePanel();
        } catch (error) {
            this.appendTradeLog(this._formatSpreadExecutionError(error, 'Spread position open failed:'));
        }
    },

    async closeAllSpreadTrades() {
        if (!this.spreadTradingUi.activePosition?.id) {
            this.appendTradeLog('No active spread position to close.');
            return;
        }
        const traceContext = this._buildSpreadTraceContext('spread-close');
        this.appendTradeLog(`Spread close click trace=${traceContext.client_trace_id} position=${this.spreadTradingUi.activePosition.id} at=${traceContext.client_clicked_at_ms}.`);
        try {
            const response = await SpreadData.close_spread_position(this.spreadTradingUi.activePosition.id, traceContext);
            if (response?.data?.status === 'CLOSED' || response?.data?.status === 'ERROR') {
                this.spreadTradingUi.activePosition = null;
                this.spreadTradingUi.historyItems = [
                    response?.data,
                    ...this.spreadTradingUi.historyItems.filter((item) => item?.id !== response?.data?.id),
                ].filter(Boolean).slice(0, 20);
            } else {
                this.spreadTradingUi.activePosition = response?.data || null;
            }
            this.appendTradeLog(`Close requested for spread position ${response?.data?.id || ''} -> ${response?.data?.status || 'UNKNOWN'}.`);
            this.renderTradePanel();
        } catch (error) {
            this.appendTradeLog(this._formatSpreadExecutionError(error, 'Close request failed:'));
        }
    },

    async recoverSpreadPosition() {
        if (!this.spreadTradingUi.activePosition?.id) {
            this.appendTradeLog('No recoverable spread position.');
            return;
        }
        try {
            const response = await SpreadData.recover_spread_position(this.spreadTradingUi.activePosition.id);
            if (response?.data?.status === 'CLOSED') {
                this.spreadTradingUi.activePosition = null;
                this.spreadTradingUi.historyItems = [response.data, ...this.spreadTradingUi.historyItems.filter((item) => item?.id !== response.data?.id)].slice(0, 20);
            } else {
                this.spreadTradingUi.activePosition = response?.data || null;
            }
            this.appendTradeLog(`Recovery requested for spread position ${response?.data?.id || ''}.`);
            this.renderTradePanel();
        } catch (error) {
            this.appendTradeLog(this._formatSpreadExecutionError(error, 'Recovery request failed:'));
        }
    },

    buildSpreadExecutionPayload(intent, options = {}) {
        if (!this.selectedSymbol) {
            return null;
        }
        const { dryRun = false, traceContext = {} } = options;
        const liveState = this.getSelectedLiveState();
        const details = this.latestDetails || {};
        const selectedNotional = parseFloat(document.getElementById('spreadTradeNotional')?.value || '0');
        const selectedLeverage = parseInt(document.getElementById('spreadTradeLeverage')?.value || '1', 10);
        const mapping = intent === 'BUY_SPREAD'
            ? {
                long_exchange: 'bybit',
                short_exchange: 'binance',
                long_symbol: details.bybit_symbol || this.selectedSymbol,
                short_symbol: details.binance_symbol || this.selectedSymbol,
                long_limit_price: parseFloat(liveState?.quotes?.bybit?.ask || details.bybit_ask || 0),
                short_limit_price: parseFloat(liveState?.quotes?.binance?.bid || details.binance_bid || 0),
            }
            : {
                long_exchange: 'binance',
                short_exchange: 'bybit',
                long_symbol: details.binance_symbol || this.selectedSymbol,
                short_symbol: details.bybit_symbol || this.selectedSymbol,
                long_limit_price: parseFloat(liveState?.quotes?.binance?.ask || details.binance_ask || 0),
                short_limit_price: parseFloat(liveState?.quotes?.bybit?.bid || details.bybit_bid || 0),
            };
        const longQty = mapping.long_limit_price > 0 ? selectedNotional / mapping.long_limit_price : 0;
        const shortQty = mapping.short_limit_price > 0 ? selectedNotional / mapping.short_limit_price : 0;
        if (!(selectedNotional > 0) || !(selectedLeverage >= 1)) {
            this.appendTradeLog('Spread execution requires positive notional and leverage.');
            return null;
        }
        if (!(mapping.long_limit_price > 0) || !(mapping.short_limit_price > 0)) {
            this.appendTradeLog('Spread execution requires live reference prices on both legs.');
            return null;
        }
        return {
            canonical_symbol: this.selectedSymbol,
            direction: intent,
            entry_order_type: 'MARKET',
            entry_notional_usdt: selectedNotional,
            ...traceContext,
            legs: {
                ...mapping,
                long_quantity: Number.isFinite(longQty) ? Number(longQty.toFixed(8)) : 0,
                short_quantity: Number.isFinite(shortQty) ? Number(shortQty.toFixed(8)) : 0,
                leverage: Number.isFinite(selectedLeverage) ? selectedLeverage : 1,
            },
        };
    },

    clearTradeLog() {
        this.spreadTradingUi.logs = [];
        this.appendTradeLog('Trade dock log cleared.');
    },

    appendTradeLog(message) {
        const timestamp = new Date().toISOString().slice(11, 19);
        this.spreadTradingUi.logs = [
            `${timestamp} ${message}`,
            ...this.spreadTradingUi.logs,
        ].slice(0, 10);
        SpreadView.renderTradeLog(this.tradeLogElementId, this.spreadTradingUi.logs);
        this.renderTradePanel();
    },

    getSelectedLiveState() {
        const liveState = this.spreadTradingUi.liveSpreadState;
        if (!this.spreadTradingUi.wsConnected || !liveState?.canonical_symbol) {
            return null;
        }
        return liveState.canonical_symbol === this.selectedSymbol ? liveState : null;
    },

    ensureLiveExecutableChartView() {
        if (this.liveExecViewPinned || !this.selectedSymbol || !this.chartPayload) {
            return;
        }
        if (this.chartToggles.spread) {
            this.liveExecViewPinned = true;
            return;
        }
        this.chartToggles = {
            ...this.chartToggles,
            spread: true,
        };
        this.liveExecViewPinned = true;
        this.syncToggleButtons();
        SpreadChart.setSeriesVisibility(this.chartToggles);
    },

    rebuildChartPresentation() {
        if (!this.chartPayload) {
            return;
        }
        this.chartPayload = this.calculateMergedChartStats(this.chartPayload);
        SpreadChart.render(this.chartPayload);
    },

    applyLiveSpreadState(data, options = {}) {
        const { logUpdate = false, skipChartUpdate = false } = options;
        const wasWsConnected = this.spreadTradingUi.wsConnected;
        this.spreadTradingUi.liveConnectionState = data?.connection_state || 'Disconnected';
        this.spreadTradingUi.wsConnected = this.spreadTradingUi.liveConnectionState !== 'Disconnected';
        this.spreadTradingUi.liveSpreadState = data || null;

        if (wasWsConnected !== this.spreadTradingUi.wsConnected) {
            this.rebuildChartPresentation();
        }

        if (
            !skipChartUpdate
            && data?.canonical_symbol
            && data.canonical_symbol === this.selectedSymbol
            && this.chartPayload
        ) {
            this.appendLiveChartPoint(data);
        }

        if (data?.canonical_symbol && data.canonical_symbol === this.selectedSymbol) {
            if (this.spreadTradingUi.wsConnected) {
                this.ensureLiveExecutableChartView();
            } else {
                this.liveExecViewPinned = false;
            }
            if (this.latestDetails && this.latestDetails.canonical_symbol === this.selectedSymbol) {
                this.renderDetails(this.latestDetails);
            } else if (this.chartPayload) {
                this.renderDetails({
                    canonical_symbol: this.selectedSymbol,
                    analytics: {},
                });
            }
        }

        if (logUpdate) {
            this.appendTradeLog(`Live spread state updated: ${this.spreadTradingUi.liveConnectionState}.`);
        }
        this.renderTradePanel();
    },

    appendLiveChartPoint(data) {
        SpreadChart.appendLivePoint?.(data);
    },

    _getLegLiveExitPrice(leg, liveState) {
        const exchangeName = String(leg?.exchange || '').toLowerCase();
        const quote = liveState?.quotes?.[exchangeName];
        if (!quote) {
            return null;
        }

        const legRole = String(leg?.leg_role || '').toUpperCase();
        let price = null;
        if (legRole === 'LONG') {
            price = quote.bid;
        } else if (legRole === 'SHORT') {
            price = quote.ask;
        } else {
            const side = String(leg?.side || '').toUpperCase();
            price = side === 'BUY' ? quote.bid : quote.ask;
        }

        const numericPrice = Number(price);
        return Number.isFinite(numericPrice) && numericPrice > 0 ? numericPrice : null;
    },

    _getActivePositionLivePnl() {
        const active = this.spreadTradingUi.activePosition;
        const liveState = this.getSelectedLiveState();
        if (
            !active?.id
            || !liveState?.is_valid
            || active?.canonical_symbol !== liveState?.canonical_symbol
            || !Array.isArray(active?.legs)
            || active?.status === 'CLOSED'
            || active?.status === 'ERROR'
        ) {
            return null;
        }

        let grossUnrealizedPnl = 0;
        for (const leg of active.legs) {
            const exitPrice = this._getLegLiveExitPrice(leg, liveState);
            const entryPrice = Number(leg?.entry_average_price ?? leg?.entry_limit_price ?? 0);
            const openedQty = Math.abs(Number(leg?.entry_filled_quantity ?? leg?.target_quantity ?? 0));
            const closedQty = Math.abs(Number(leg?.close_filled_quantity ?? 0));
            const remainingQty = Math.max(0, openedQty - closedQty);
            if (!Number.isFinite(entryPrice) || entryPrice <= 0 || !Number.isFinite(exitPrice) || exitPrice <= 0 || remainingQty <= 0) {
                continue;
            }

            const isLong = String(leg?.leg_role || '').toUpperCase() === 'LONG';
            grossUnrealizedPnl += isLong
                ? (exitPrice - entryPrice) * remainingQty
                : (entryPrice - exitPrice) * remainingQty;
        }

        const realizedPnl = Number(active?.realized_pnl ?? 0);
        const totalFees = Number(active?.total_fees ?? 0);
        return {
            grossUnrealizedPnl,
            totalFees,
            netPnl: realizedPnl + grossUnrealizedPnl - totalFees,
        };
    },

    renderTradePanel() {
        const symbol = document.getElementById('spreadTradeSymbol');
        const connectionBadge = document.getElementById('spreadTradeConnectionBadge');
        const activityBadge = document.getElementById('spreadTradeActivityBadge');
        const scannerState = document.getElementById('spreadTradeScannerState');
        const wsState = document.getElementById('spreadTradeWsState');
        const scannerStatus = document.getElementById('spreadTradeScannerStatus');
        const executionNote = document.getElementById('spreadTradeExecutionNote');
        const targetSpread = document.getElementById('spreadTradeTargetSpread');
        const startButtons = [
            document.getElementById('btnSpreadStartScanning'),
            document.getElementById('btnSpreadTradeStartScanning'),
        ];
        const wsButtons = [
            document.getElementById('btnSpreadConnectWs'),
            document.getElementById('btnSpreadTradeConnectWs'),
        ];

        const liveState = this.getSelectedLiveState() || {};
        const streamStatuses = liveState.streams || {};
        const quoteStreamsConnected = streamStatuses.binance_orderbook === 'connected'
            && streamStatuses.bybit_orderbook === 'connected';
        const tradesDegraded = [streamStatuses.binance_trades, streamStatuses.bybit_trades]
            .some((status) => status && status !== 'connected');
        const streamSummary = this.spreadTradingUi.wsConnected
            ? `Quotes: Bn ${streamStatuses.binance_orderbook || 'offline'} / By ${streamStatuses.bybit_orderbook || 'offline'} | Trades: Bn ${streamStatuses.binance_trades || 'offline'} / By ${streamStatuses.bybit_trades || 'offline'}`
            : 'Connect spread-trading WS before execution wiring';
        const selected = this.selectedSymbol || 'No symbol';
        if (symbol) {
            symbol.textContent = selected;
        }
        if (connectionBadge) {
            connectionBadge.textContent = this.spreadTradingUi.liveConnectionState === 'Disconnected'
                ? 'WS offline'
                : this.spreadTradingUi.liveConnectionState;
            connectionBadge.classList.toggle('live', this.spreadTradingUi.wsConnected);
        }
        if (activityBadge) {
            activityBadge.textContent = this.spreadTradingUi.scanning ? 'Scanning' : 'Idle';
            activityBadge.classList.toggle('live', this.spreadTradingUi.scanning);
        }
        if (scannerState) {
            scannerState.textContent = this.spreadTradingUi.scanning ? 'Active' : 'Idle';
        }
        if (wsState) {
            wsState.textContent = this.spreadTradingUi.liveConnectionState;
        }
        if (scannerStatus) {
            scannerStatus.textContent = this.spreadTradingUi.scanning
                ? `Searching ${selected}`
                : 'Waiting for activation';
        }
        if (executionNote) {
            if (!this.spreadTradingUi.wsConnected) {
                executionNote.textContent = streamSummary;
            } else if (!quoteStreamsConnected && liveState.display_spread_pct != null) {
                executionNote.textContent = `Seeded market snapshot loaded. Waiting for live orderbook streams. ${streamSummary}`;
            } else if (this.spreadTradingUi.liveConnectionState === 'Stale') {
                executionNote.textContent = `Quotes stale (> ${liveState.stale_after_ms || 1000} ms). Waiting for fresh bid/ask updates.`;
            } else if (tradesDegraded) {
                executionNote.textContent = `Executable spread live via quotes. Raw spread degraded because trade stream is unavailable. ${streamSummary}`;
            } else {
                executionNote.textContent = `Live executable spread stream active. ${streamSummary}`;
            }
        }
        if (targetSpread) {
            targetSpread.textContent = liveState.display_spread_pct != null
                ? this.formatSignedPercent(liveState.display_spread_pct)
                : (selected === 'No symbol'
                ? 'Use selected opportunity'
                : `${selected} selected`);
        }

        startButtons.forEach((button) => {
            if (!button) {
                return;
            }
            button.textContent = this.spreadTradingUi.scanning ? 'Pause scanning' : 'Start scanning';
            button.classList.toggle('active', this.spreadTradingUi.scanning);
        });

        wsButtons.forEach((button) => {
            if (!button) {
                return;
            }
            button.textContent = this.spreadTradingUi.wsConnected ? 'Disconnect WS' : 'Connect WS';
            button.classList.toggle('active', this.spreadTradingUi.wsConnected);
        });

        this.renderActivePosition();
        this.renderPositionHistory();
    },

    renderActivePosition() {
        const card = document.getElementById('spreadActivePositionCard');
        const empty = document.getElementById('spreadActivePositionEmpty');
        const status = document.getElementById('spreadActivePositionStatus');
        const pnl = document.getElementById('spreadActivePositionPnl');
        const fees = document.getElementById('spreadActivePositionFees');
        const direction = document.getElementById('spreadActivePositionSide');
        const closeButton = document.getElementById('btnSpreadClosePosition');
        const recoverButton = document.getElementById('btnSpreadRecoverPosition');
        const active = this.spreadTradingUi.activePosition;
        const activePnl = this._getActivePositionLivePnl();
        if (!card) {
            return;
        }
        if (empty) {
            empty.style.display = active ? 'none' : 'block';
        }
        if (status) {
            status.textContent = active?.status || 'Idle';
        }
        if (pnl) {
            pnl.textContent = active ? this.formatSignedNumber(activePnl?.netPnl ?? active.net_pnl) : '-';
        }
        if (fees) {
            fees.textContent = active ? this.formatSignedNumber(activePnl?.totalFees ?? active.total_fees) : '-';
        }
        if (direction) {
            direction.textContent = active?.direction || '-';
        }
        if (closeButton) {
            closeButton.disabled = !active?.id;
        }
        if (recoverButton) {
            recoverButton.disabled = !(active?.id && active?.status === 'CLOSE_FAILED');
        }
    },

    renderPositionHistory() {
        const list = document.getElementById('spreadPositionHistory');
        if (!list) {
            return;
        }
        const items = this.spreadTradingUi.historyItems || [];
        if (!items.length) {
            list.innerHTML = '<div class="spread-position-history-empty">No spread history yet</div>';
            return;
        }
        list.innerHTML = items.map((item) => `
            <div class="spread-position-history-item">
                <strong>${item.canonical_symbol || item.id || 'Spread position'}</strong>
                <span>${item.direction || '-'}</span>
                <span>Status: ${item.status || '-'}</span>
                <span>Net PnL: ${this.formatSignedNumber(item.net_pnl)}</span>
            </div>
        `).join('');
    },
};
