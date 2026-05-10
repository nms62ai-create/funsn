const SpreadChart = {
    chart: null,
    callbacks: {
        onViewportChange: null,
        onOlderWindowNeeded: null,
    },
    visibility: {
        prices: true,
        spread: true,
        zScore: false,
        stdBands: true,
    },
    lastPayload: null,
    listenersBound: false,
    skipNextChartVisibilitySync: false,
    acceptNextViewportAsLive: false,
    tooltipLocked: false,
    pendingLivePayload: null,
    isLive: true,
    zoomState: {
        start: 80,
        end: 100,
        startValue: null,
        endValue: null,
    },

    setCallbacks(callbacks = {}) {
        this.callbacks = {
            ...this.callbacks,
            ...callbacks,
        };
    },

    getInstance() {
        const container = document.getElementById('spreadChartContainer');
        if (!container) {
            return null;
        }
        if (!this.chart && window.echarts) {
            this.chart = window.echarts.init(container);
        }
        return this.chart;
    },

    setLiveState(isLive) {
        this.isLive = Boolean(isLive);
        if (this.isLive) {
            this.zoomState = {
                start: 80,
                end: 100,
                startValue: null,
                endValue: null,
            };
        }
    },

    setSeriesVisibility(visibility = {}) {
        this.visibility = {
            ...this.visibility,
            ...visibility,
        };
        this.skipNextChartVisibilitySync = true;
        if (this.lastPayload) {
            this.render(this.lastPayload);
        }
    },

    jumpToNow() {
        const chart = this.getInstance();
        if (!chart) {
            return;
        }
        this.zoomState = {
            start: 80,
            end: 100,
            startValue: null,
            endValue: null,
        };
        this.acceptNextViewportAsLive = true;
        chart.dispatchAction({
            type: 'dataZoom',
            start: this.zoomState.start,
            end: this.zoomState.end,
        });
        this.callbacks.onViewportChange?.({ isLive: true, needsOlderWindow: false });
    },

    appendLivePoint(liveState) {
        if (!this.lastPayload || !liveState?.canonical_symbol) {
            return;
        }
        if (this.tooltipLocked) {
            this.pendingLivePayload = liveState;
            return;
        }
        const timestamp = new Date(liveState.updated_at_ms || Date.now()).toISOString();
        const midPriceFromQuote = (quote) => {
            const bid = Number(quote?.bid);
            const ask = Number(quote?.ask);
            if (!Number.isFinite(bid) || !Number.isFinite(ask)) {
                return null;
            }
            return (bid + ask) / 2;
        };
        const append = (series, value) => {
            if (!Array.isArray(series) || !Number.isFinite(Number(value))) {
                return series;
            }
            const next = [...series];
            if (next.length && next[next.length - 1][0] === timestamp) {
                next[next.length - 1] = [timestamp, Number(value)];
            } else {
                next.push([timestamp, Number(value)]);
            }
            return next;
        };

        this.lastPayload.series.prices.binance = append(
            this.lastPayload.series?.prices?.binance || [],
            liveState.trades?.binance?.price ?? midPriceFromQuote(liveState.quotes?.binance),
        );
        this.lastPayload.series.prices.bybit = append(
            this.lastPayload.series?.prices?.bybit || [],
            liveState.trades?.bybit?.price ?? midPriceFromQuote(liveState.quotes?.bybit),
        );
        this.lastPayload.series.spread.raw = append(
            this.lastPayload.series?.spread?.raw || [],
            liveState.raw_spread_pct,
        );
        this.lastPayload.series.spread.tradeable_spread = append(
            this.lastPayload.series?.spread?.tradeable_spread || [],
            liveState.display_spread_pct,
        );
        this.lastPayload.series.spread.display = append(
            this.lastPayload.series?.spread?.display || [],
            liveState.display_spread_pct,
        );
        this.render(this.lastPayload);
    },

    flushPendingLiveRender() {
        if (!this.pendingLivePayload) {
            return;
        }
        const pending = this.pendingLivePayload;
        this.pendingLivePayload = null;
        this.appendLivePoint(pending);
    },

    _bindListeners(chart) {
        if (!chart || this.listenersBound) {
            return;
        }
        chart.on('datazoom', () => {
            const viewport = this.syncViewportFromChart(chart);
            const start = Number(viewport.start ?? 0);
            const isLive = this.acceptNextViewportAsLive;
            this.acceptNextViewportAsLive = false;
            const needsOlderWindow = start <= 1;
            this.callbacks.onViewportChange?.({ isLive, needsOlderWindow });
            if (needsOlderWindow) {
                this.callbacks.onOlderWindowNeeded?.();
            }
        });
        chart.on('legendselectchanged', (event) => {
            const visibility = this._selectionToVisibility(event?.selected || {});
            this.visibility = {
                ...this.visibility,
                ...visibility,
            };
            this.callbacks.onSeriesVisibilityChange?.(this.visibility);
        });
        chart.on('showTip', () => {
            this.tooltipLocked = true;
        });
        chart.on('hideTip', () => {
            this.tooltipLocked = false;
            this.flushPendingLiveRender();
        });
        chart.on('globalout', () => {
            this.tooltipLocked = false;
            this.flushPendingLiveRender();
        });
        this.listenersBound = true;
    },

    _selectionToVisibility(selected = {}) {
        return {
            prices: Boolean(selected.Binance) || Boolean(selected.Bybit),
            spread: Boolean(selected.Spread),
            zScore: Boolean(selected['Z-score']),
            stdBands: (
                Boolean(selected['Std +1'])
                || Boolean(selected['Std -1'])
                || Boolean(selected['Std +2'])
                || Boolean(selected['Std -2'])
            ),
        };
    },

    syncViewportFromChart(chart) {
        const slider = chart?.getOption?.()?.dataZoom?.[0] || {};
        const nextState = {
            start: Number(slider.start ?? this.zoomState.start ?? 0),
            end: Number(slider.end ?? this.zoomState.end ?? 100),
            startValue: slider.startValue ?? this.zoomState.startValue ?? null,
            endValue: slider.endValue ?? this.zoomState.endValue ?? null,
        };
        this.zoomState = nextState;
        return nextState;
    },

    syncVisibilityFromChart(chart) {
        const selected = chart?.getOption?.()?.legend?.[0]?.selected;
        if (!selected) {
            return;
        }
        this.visibility = {
            ...this.visibility,
            ...this._selectionToVisibility(selected),
        };
        this.callbacks.onSeriesVisibilityChange?.(this.visibility);
    },

    _emptyState(container, text) {
        container.innerHTML = `<div class="empty-state" style="padding: 20px;"><span>${text}</span></div>`;
    },

    _buildSeries(payload) {
        const priceSeries = payload?.series?.prices || {};
        const spreadSeries = payload?.series?.spread || {};
        const stdBands = spreadSeries.std_bands || {};
        const zeroLine = {
            symbol: 'none',
            silent: true,
            lineStyle: {
                color: 'rgba(226, 232, 240, 0.55)',
                type: 'solid',
                width: 1,
            },
            data: [{ yAxis: 0 }],
        };

        return [
            {
                name: 'Binance',
                type: 'line',
                showSymbol: false,
                smooth: false,
                xAxisIndex: 0,
                yAxisIndex: 0,
                data: priceSeries.binance || [],
                lineStyle: { width: 2, color: '#3b82f6' },
                itemStyle: { color: '#3b82f6' },
            },
            {
                name: 'Bybit',
                type: 'line',
                showSymbol: false,
                smooth: false,
                xAxisIndex: 0,
                yAxisIndex: 0,
                data: priceSeries.bybit || [],
                lineStyle: { width: 2, color: '#10b981' },
                itemStyle: { color: '#10b981' },
            },
            {
                name: 'Spread',
                type: 'line',
                showSymbol: false,
                smooth: false,
                xAxisIndex: 1,
                yAxisIndex: 1,
                data: spreadSeries.display || [],
                lineStyle: { width: 2, color: '#f59e0b' },
                itemStyle: { color: '#f59e0b' },
                markLine: zeroLine,
            },
            {
                name: 'Std +1',
                type: 'line',
                showSymbol: false,
                xAxisIndex: 1,
                yAxisIndex: 1,
                data: stdBands.pos_1 || [],
                lineStyle: { width: 1, color: 'rgba(59,130,246,0.55)', type: 'dotted' },
                itemStyle: { color: 'rgba(59,130,246,0.55)' },
            },
            {
                name: 'Std -1',
                type: 'line',
                showSymbol: false,
                xAxisIndex: 1,
                yAxisIndex: 1,
                data: stdBands.neg_1 || [],
                lineStyle: { width: 1, color: 'rgba(59,130,246,0.55)', type: 'dotted' },
                itemStyle: { color: 'rgba(59,130,246,0.55)' },
            },
            {
                name: 'Std +2',
                type: 'line',
                showSymbol: false,
                xAxisIndex: 1,
                yAxisIndex: 1,
                data: stdBands.pos_2 || [],
                lineStyle: { width: 1, color: 'rgba(148,163,184,0.45)', type: 'dashed' },
                itemStyle: { color: 'rgba(148,163,184,0.45)' },
            },
            {
                name: 'Std -2',
                type: 'line',
                showSymbol: false,
                xAxisIndex: 1,
                yAxisIndex: 1,
                data: stdBands.neg_2 || [],
                lineStyle: { width: 1, color: 'rgba(148,163,184,0.45)', type: 'dashed' },
                itemStyle: { color: 'rgba(148,163,184,0.45)' },
            },
            {
                name: 'Z-score',
                type: 'bar',
                xAxisIndex: 1,
                yAxisIndex: 2,
                data: spreadSeries.z_score || [],
                itemStyle: { color: '#8b5cf6', opacity: 0.45 },
                barMaxWidth: 10,
            },
        ];
    },

    _applyLegendSelection(option) {
        option.legend = {
            top: 0,
            textStyle: { color: '#94a3b8' },
            selected: {
                Binance: this.visibility.prices,
                Bybit: this.visibility.prices,
                Spread: this.visibility.spread,
                'Std +1': this.visibility.stdBands,
                'Std -1': this.visibility.stdBands,
                'Std +2': this.visibility.stdBands,
                'Std -2': this.visibility.stdBands,
                'Z-score': this.visibility.zScore,
            },
        };
        return option;
    },

    render(payload) {
        const container = document.getElementById('spreadChartContainer');
        if (!container) {
            return;
        }
        this.lastPayload = payload;

        const priceSeries = payload?.series?.prices;
        const hasData = Array.isArray(priceSeries?.binance) && priceSeries.binance.length;
        if (!hasData) {
            this._emptyState(container, 'No chart data yet');
            return;
        }

        const chart = this.getInstance();
        if (!chart) {
            this._emptyState(container, 'Failed to load chart');
            return;
        }
        this._bindListeners(chart);
        if (this.skipNextChartVisibilitySync) {
            this.skipNextChartVisibilitySync = false;
        } else {
            this.syncVisibilityFromChart(chart);
        }
        this.syncViewportFromChart(chart);

        const dataZoom = this.isLive
            ? [
                {
                    type: 'inside',
                    xAxisIndex: [0, 1],
                    start: this.zoomState.start,
                    end: this.zoomState.end,
                },
                {
                    type: 'slider',
                    xAxisIndex: [0, 1],
                    height: 18,
                    bottom: 4,
                    start: this.zoomState.start,
                    end: this.zoomState.end,
                },
            ]
            : [
                {
                    type: 'inside',
                    xAxisIndex: [0, 1],
                    startValue: this.zoomState.startValue,
                    endValue: this.zoomState.endValue,
                },
                {
                    type: 'slider',
                    xAxisIndex: [0, 1],
                    height: 18,
                    bottom: 4,
                    startValue: this.zoomState.startValue,
                    endValue: this.zoomState.endValue,
                },
            ];

        const option = this._applyLegendSelection({
            animation: false,
            backgroundColor: 'transparent',
            axisPointer: {
                link: [{ xAxisIndex: 'all' }],
            },
            tooltip: {
                trigger: 'axis',
                backgroundColor: '#111827',
                borderColor: '#1e293b',
                textStyle: { color: '#e2e8f0' },
            },
            dataZoom,
            xAxis: [
                { type: 'time', gridIndex: 0, axisLabel: { color: '#64748b' } },
                { type: 'time', gridIndex: 1, axisLabel: { color: '#64748b' } },
            ],
            yAxis: [
                { type: 'value', gridIndex: 0, position: 'right', axisLabel: { color: '#94a3b8' }, splitLine: { lineStyle: { color: 'rgba(30,41,59,0.45)' } } },
                { type: 'value', gridIndex: 1, position: 'right', axisLabel: { color: '#94a3b8', formatter: '{value}%' }, splitLine: { lineStyle: { color: 'rgba(30,41,59,0.45)' } } },
                { type: 'value', gridIndex: 1, position: 'left', axisLabel: { color: '#8b5cf6' }, splitLine: { show: false } },
            ],
            grid: [
                { left: 56, right: 42, top: 28, height: '34%' },
                { left: 56, right: 42, top: '48%', height: '36%' },
            ],
            series: this._buildSeries(payload),
        });

        chart.setOption(option, true);
        chart.resize();
    },
};
