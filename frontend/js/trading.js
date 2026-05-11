/**
 * Trading tab - task creation, active task display, and log window.
 */

const Trading = {
    activeTasks: {},
    completedTaskIds: new Set(),
    logEntries: [],
    maxLogEntries: 500,
    countdownTicker: null,

    init() {
        const startBtn = document.getElementById('btnStartTrade');
        if (startBtn) {
            startBtn.addEventListener('click', () => {
                this.createAndStartTask();
            });
        }

        const emergencyBtn = document.getElementById('btnEmergencyStop');
        if (emergencyBtn) {
            emergencyBtn.addEventListener('click', () => {
                this.emergencyStopAll();
            });
        }

        const clearLogBtn = document.getElementById('btnClearLog');
        if (clearLogBtn) {
            clearLogBtn.addEventListener('click', () => {
                this.logEntries = [];
                const logWindow = document.getElementById('logWindow');
                if (logWindow) {
                    logWindow.innerHTML = '<div class="log-entry log-info">[--:--:--.---] Лог очищен</div>';
                }
            });
        }

        // ── Liquidity Catch panel logic ──
        this._initLCPanel();

        WS.on('task_created', (data) => {
            this.completedTaskIds.delete(data.id);
            this.activeTasks[data.id] = data;
            this.renderActiveTasks();
            this.addLog(`Задача создана: ${data.symbol} @ ${data.exchange}`, 'INFO');
        });

        WS.on('task_started', (data) => {
            if (this.activeTasks[data.task_id]) {
                this.activeTasks[data.task_id].state = 'MONITORING';
            }
            this.renderActiveTasks();
        });

        WS.on('task_stopped', (data) => {
            delete this.activeTasks[data.task_id];
            this.renderActiveTasks();
            this.addLog(`Задача остановлена: ${data.task_id.substring(0, 8)}`, 'WARNING');
        });

        WS.on('trade_status', (data) => {
            if (data.state === 'DONE' || data.state === 'ERROR') {
                this.completedTaskIds.add(data.task_id);
                delete this.activeTasks[data.task_id];
                this.renderActiveTasks();
                if (typeof History !== 'undefined' && History.load) {
                    History.load();
                }
            } else {
                if (this.completedTaskIds.has(data.task_id)) {
                    return;
                }
                // If task is unknown (e.g. created via Telegram), add it
                if (!this.activeTasks[data.task_id] && data.symbol) {
                    this.activeTasks[data.task_id] = {
                        id: data.task_id,
                        symbol: data.symbol,
                        exchange: data.exchange,
                        quantity: parseFloat(data.quantity),
                        funding_rate: parseFloat(data.funding_rate || 0),
                        ff_pct: parseFloat(data.ff_pct || 0),
                        notional_usdt: data.notional_usdt,
                        t0_time: data.t0_time,
                        state: data.state
                    };
                } else if (this.activeTasks[data.task_id]) {
                    Object.assign(this.activeTasks[data.task_id], data, { state: data.state });
                }
                if (data.lc_analysis) {
                    this.updateLCAnalysis(data.lc_analysis);
                }
                this.renderActiveTasks();
            }
        });

        WS.on('log_entry', (data) => {
            this.addLog(data.message, data.level);
        });

        WS.on('active_tasks', (data) => {
            this.activeTasks = {};
            (data.tasks || []).forEach((t) => {
                this.completedTaskIds.delete(t.id);
                this.activeTasks[t.id] = t;
            });
            this.renderActiveTasks();
        });

        WS.on('init', (data) => {
            if (data.active_tasks) {
                this.activeTasks = {};
                data.active_tasks.forEach((t) => {
                    this.completedTaskIds.delete(t.id);
                    this.activeTasks[t.id] = t;
                });
                this.renderActiveTasks();
            }
        });

        if (!this.countdownTicker) {
            this.countdownTicker = setInterval(() => {
                if (Object.keys(this.activeTasks).length > 0) {
                    this.renderActiveTasks();
                }
            }, 1000);
        }
    },

    formatCountdown(t0Time) {
        if (!t0Time) return '--:--:--';

        let normalized = String(t0Time);
        const noZoneIso = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?$/;
        if (noZoneIso.test(normalized)) {
            normalized += 'Z';
        }

        const targetMs = Date.parse(normalized);
        if (Number.isNaN(targetMs)) return '--:--:--';

        let totalSec = Math.floor((targetMs - Date.now()) / 1000);
        if (totalSec < 0) totalSec = 0;

        const hh = String(Math.floor(totalSec / 3600)).padStart(2, '0');
        const mm = String(Math.floor((totalSec % 3600) / 60)).padStart(2, '0');
        const ss = String(totalSec % 60).padStart(2, '0');
        return `${hh}:${mm}:${ss}`;
    },

    formatPercent(value) {
        const n = Number.parseFloat(value || 0);
        return `${(n * 100).toFixed(2)}%`;
    },

    formatNumber(value, decimals = 4) {
        const n = Number.parseFloat(value);
        if (!Number.isFinite(n)) return '-';
        return n.toLocaleString('en-US', {
            minimumFractionDigits: 0,
            maximumFractionDigits: decimals,
        });
    },

    formatTaskMetrics(task) {
        const qty = this.formatNumber(task.quantity, 8);
        const notional = Number.parseFloat(task.notional_usdt);
        const volume = Number.isFinite(notional) && notional > 0
            ? `$${this.formatNumber(notional, 2)} / ${qty} коинов`
            : `${qty} коинов`;
        return `Объём: ${volume} | Проскал: ${this.formatPercent(task.ff_pct)} | TP: ${this.formatPercent(task.funding_rate)}`;
    },

    async createAndStartTask() {
        const exchange = document.getElementById('tradeExchange')?.value || 'binance';
        const symbol = document.getElementById('tradeSymbol')?.value?.trim().toUpperCase();
        const t0 = document.getElementById('tradeT0')?.value?.trim();
        const quantity = document.getElementById('tradeQuantity')?.value;
        const quantityMode = document.getElementById('tradeQuantityMode')?.value || 'usdt';
        const funding = document.getElementById('tradeFunding')?.value;
        const ff = document.getElementById('tradeFF')?.value || '0';
        const leverage = document.getElementById('tradeLeverage')?.value;
        const strategy = document.querySelector('input[name="strategy"]:checked')?.value || 'A';

        if (!symbol) {
            this.addLog('ОШИБКА: Укажите инструмент', 'ERROR');
            return;
        }
        if (!t0) {
            this.addLog('ОШИБКА: Укажите время T0', 'ERROR');
            return;
        }
        if (!quantity || parseFloat(quantity) <= 0) {
            this.addLog('ОШИБКА: Укажите объем > 0', 'ERROR');
            return;
        }
        if (!funding || parseFloat(funding) <= 0) {
            this.addLog('ОШИБКА: Укажите величину фандинга > 0', 'ERROR');
            return;
        }
        if (strategy === 'L1' && exchange !== 'binance') {
            this.addLog('ERROR: L1 is available only on Binance', 'ERROR');
            return;
        }
        if (strategy === 'W' && exchange !== 'bybit') {
            this.addLog('ERROR: W is available only on Bybit', 'ERROR');
            return;
        }

        const btn = document.getElementById('btnStartTrade');
        if (btn) {
            btn.disabled = true;
            btn.textContent = '⏳ Создание...';
        }

        // Build task payload
        const payload = {
            exchange,
            symbol,
            t0_time: t0,
            quantity: parseFloat(quantity),
            quantity_mode: quantityMode,
            funding_rate: parseFloat(funding) / 100,
            ff_pct: Math.abs(parseFloat(ff) || 0) / 100,
            strategy,
            leverage: parseInt(leverage, 10) || 5,
            auto_start: true,
        };

        // Append LC-specific parameters when a Liquidity Catch strategy is selected
        if (strategy === 'L') {
            const lcPayload = this._getLCPayload();
            if (!lcPayload) return; // validation failed
            Object.assign(payload, lcPayload);
        } else if (strategy === 'L1') {
            Object.assign(payload, this._getL1Payload());
        } else if (strategy === 'W') {
            Object.assign(payload, this._getWallPayload());
        } else if (strategy === 'S') {
            Object.assign(payload, this._getSdkPayload());
        }

        let taskId = null;
        try {
            const createResp = await TradingApi.create_task(payload);

            taskId = createResp.data?.id;
            if (!taskId) {
                this.addLog('ОШИБКА: Не удалось создать задачу', 'ERROR');
                return;
            }

            // Request/response path does not emit WS broadcast handlers, so update UI immediately.
            this.activeTasks[taskId] = createResp.data;
            this.renderActiveTasks();
            this.addLog(`Задача создана: ${symbol} @ ${exchange}`, 'INFO');

            if (this.activeTasks[taskId]) {
                this.activeTasks[taskId].state = 'MONITORING';
                this.renderActiveTasks();
            }
            this.addLog(`🚀 Задача запущена: ${symbol} @ ${exchange} | T0=${t0} UTC`, 'INFO');
        } catch (err) {
            if (taskId && this.activeTasks[taskId]) {
                delete this.activeTasks[taskId];
                this.renderActiveTasks();
            }
            this.addLog(`ОШИБКА: ${err.message}`, 'ERROR');
        } finally {
            if (btn) {
                btn.disabled = false;
                btn.textContent = '🚀 СТАРТ';
            }
        }
    },

    async emergencyStopAll() {
        const btn = document.getElementById('btnEmergencyStop');
        const stoppedTaskIds = Object.keys(this.activeTasks);
        if (btn) {
            btn.disabled = true;
            btn.textContent = '⏳ ОТМЕНА...';
        }

        try {
            const resp = await TradingApi.emergency_stop();
            stoppedTaskIds.forEach((taskId) => this.completedTaskIds.add(taskId));
            this.activeTasks = {};
            this.renderActiveTasks();

            const result = resp?.data || {};
            const stoppedTasks = result.stopped_tasks ?? 0;
            this.addLog(`⛔ Аварийный стоп: задач остановлено ${stoppedTasks}`, 'WARNING');

            const exchanges = result.exchanges || {};
            Object.keys(exchanges).forEach((name) => {
                const ex = exchanges[name] || {};
                const cancelled = ex.cancelled_symbols ?? 0;
                const closed = ex.closed_positions ?? 0;
                const errors = Array.isArray(ex.errors) ? ex.errors : [];
                this.addLog(`[${name}] снято ордеров: ${cancelled} | закрыто позиций: ${closed}`, errors.length ? 'WARNING' : 'INFO');
                errors.forEach((msg) => this.addLog(`[${name}] ${msg}`, 'ERROR'));
            });
        } catch (err) {
            this.addLog(`ОШИБКА аварийного стопа: ${err.message}`, 'ERROR');
        } finally {
            if (btn) {
                btn.disabled = false;
                btn.textContent = '⛔ СТОП ВСЕ';
            }
        }
    },

    renderActiveTasks() {
        const container = document.getElementById('activeTasksList');
        const countEl = document.getElementById('activeTaskCount');
        if (!container) return;

        const tasks = Object.values(this.activeTasks);
        if (countEl) countEl.textContent = String(tasks.length);

        if (tasks.length === 0) {
            container.innerHTML = `<div class="empty-state" style="padding: 20px;"><span>Нет активных задач</span></div>`;
            return;
        }

        container.innerHTML = tasks.map((t) => {
            const stateClass = `state-${(t.state || 'idle').toLowerCase()}`;
            const countdown = this.formatCountdown(t.t0_time);
            const stateLabels = {
                IDLE: '⏸ Ожидание',
                MONITORING: '👁 Ожидание прогрева',
                WARMUP: '🔥 Прогрев',
                EXECUTING: '⚡ Исполнение',
                WAITING_FILL: '⏳ Ожидание заполнения',
                CLOSING: '📤 Закрытие',
                DONE: '✅ Завершено',
                ERROR: '❌ Ошибка',
                // LC-specific states
                ANALYZING: '📊 Анализ',
                HEATMAP: '🔵 Heatmap',
                LADDER_PLACED: '🟢 Ladder',
                BLACKOUT: '🔴 BLACKOUT',
                RECONCILING: '🟠 Сверка',
                MANAGING: '🟢 TP/SL',
            };
            const stateLabel = stateLabels[t.state] || t.state;
            const metrics = this.formatTaskMetrics(t);

            return `<div class="task-card ${stateClass}">
                <div class="task-info">
                    <div class="task-main">
                        <span class="task-symbol">${t.symbol}</span>
                        <span style="color: var(--text-muted);">${t.exchange}</span>
                        <span class="task-state badge badge-info">${stateLabel}</span>
                        <span style="color: var(--text-muted); font-size: 11px;">До T0: ${countdown}</span>
                    </div>
                    <div class="task-metrics">${metrics}</div>
                </div>
                <button class="btn btn-danger btn-sm" onclick="Trading.stopTask('${t.id}')">Отмена</button>
            </div>`;
        }).join('');
    },

    async stopTask(taskId) {
        try {
            await TradingApi.stop_task(taskId);
            this.completedTaskIds.add(taskId);
            if (this.activeTasks[taskId]) {
                delete this.activeTasks[taskId];
                this.renderActiveTasks();
            }
            this.addLog(`Задача остановлена: ${taskId.substring(0, 8)}`, 'WARNING');
        } catch (err) {
            this.addLog(`Ошибка остановки: ${err.message}`, 'ERROR');
        }
    },

    addLog(message, level = 'INFO') {
        const logWindow = document.getElementById('logWindow');
        if (!logWindow) return;

        if (this.logEntries.length >= this.maxLogEntries) {
            this.logEntries.shift();
        }
        this.logEntries.push({ message, level });

        const levelClass = {
            INFO: 'log-info',
            WARNING: 'log-warning',
            ERROR: 'log-error',
            SUCCESS: 'log-success',
        }[level] || 'log-info';

        const entry = document.createElement('div');
        entry.className = `log-entry ${levelClass}`;
        entry.textContent = message;
        logWindow.appendChild(entry);
        logWindow.scrollTop = logWindow.scrollHeight;
    },

    // ── LC Panel internals ──────────────────────────────────

    _initLCPanel() {
        const lcPanel = document.getElementById('lcPanel');
        const testToggle = document.getElementById('lcTestMode');
        const testWarning = document.getElementById('lcTestWarning');
        const ladderCountSel = document.getElementById('lcLadderCount');

        // Show/hide LC panel when strategy changes
        document.querySelectorAll('input[name="strategy"]').forEach((radio) => {
            radio.addEventListener('change', () => {
                if (radio.checked) this._setLCPanelMode(radio.value);
            });
        });
        const selectedStrategy = document.querySelector('input[name="strategy"]:checked')?.value || 'A';
        this._setLCPanelMode(selectedStrategy);

        // Test mode toggle
        if (testToggle) {
            testToggle.addEventListener('change', () => {
                if (testWarning) {
                    testWarning.classList.toggle('visible', testToggle.checked);
                }
            });
        }

        // Ladder count → show/hide 3rd weight
        if (ladderCountSel) {
            ladderCountSel.addEventListener('change', () => {
                this._updateWeightInputs();
            });
        }

        // Weight validation on input
        ['lcWeight0', 'lcWeight1', 'lcWeight2'].forEach((id) => {
            const el = document.getElementById(id);
            if (el) el.addEventListener('input', () => this._validateWeights());
        });
    },

    _setLCPanelMode(strategy) {
        const lcPanel = document.getElementById('lcPanel');
        const wallPanel = document.getElementById('wallPanel');
        const sdkPanel = document.getElementById('sdkPanel');
        const title = document.querySelector('#lcPanel .lc-panel-title');
        const isLC = strategy === 'L' || strategy === 'L1';
        if (lcPanel) {
            lcPanel.classList.toggle('visible', isLC);
            lcPanel.classList.toggle('lc-simple', strategy === 'L1');
        }
        if (wallPanel) {
            wallPanel.classList.toggle('visible', strategy === 'W');
        }
        if (sdkPanel) {
            sdkPanel.classList.toggle('visible', strategy === 'S');
        }
        if (title) {
            title.textContent = strategy === 'L1' ? 'Liquidity Catch L1' : 'Liquidity Catch';
        }
    },

    _updateWeightInputs() {
        const count = parseInt(document.getElementById('lcLadderCount')?.value || '3', 10);
        const w2 = document.getElementById('lcWeight2');
        const sep2 = document.querySelectorAll('.lc-weight-sep')[1];
        if (count === 2) {
            if (w2) w2.style.display = 'none';
            if (sep2) sep2.style.display = 'none';
            // Set default 2-order weights
            const w0 = document.getElementById('lcWeight0');
            const w1 = document.getElementById('lcWeight1');
            if (w0 && w0.value === '20') w0.value = '35';
            if (w1 && w1.value === '30') w1.value = '65';
        } else {
            if (w2) w2.style.display = '';
            if (sep2) sep2.style.display = '';
            const w0 = document.getElementById('lcWeight0');
            const w1 = document.getElementById('lcWeight1');
            if (w0 && w0.value === '35') w0.value = '20';
            if (w1 && w1.value === '65') w1.value = '30';
            if (w2) w2.value = '50';
        }
        this._validateWeights();
    },

    _validateWeights() {
        const count = parseInt(document.getElementById('lcLadderCount')?.value || '3', 10);
        const w0 = parseInt(document.getElementById('lcWeight0')?.value || '0', 10);
        const w1 = parseInt(document.getElementById('lcWeight1')?.value || '0', 10);
        const w2 = count === 3 ? parseInt(document.getElementById('lcWeight2')?.value || '0', 10) : 0;
        const total = w0 + w1 + w2;
        const totalEl = document.getElementById('lcWeightTotal');
        if (totalEl) {
            totalEl.textContent = `= ${total}%`;
            totalEl.classList.toggle('invalid', total !== 100);
        }
        return total === 100;
    },

    _getLCPayload() {
        if (!this._validateWeights()) {
            this.addLog('ОШИБКА: Веса ladder должны давать 100%', 'ERROR');
            const btn = document.getElementById('btnStartTrade');
            if (btn) { btn.disabled = false; btn.textContent = '🚀 СТАРТ'; }
            return null;
        }
        const count = parseInt(document.getElementById('lcLadderCount')?.value || '3', 10);
        const weights = [parseFloat(document.getElementById('lcWeight0')?.value || '20') / 100];
        weights.push(parseFloat(document.getElementById('lcWeight1')?.value || '30') / 100);
        if (count === 3) {
            weights.push(parseFloat(document.getElementById('lcWeight2')?.value || '50') / 100);
        }
        return {
            lc_ladder_count: count,
            lc_ladder_weights: weights,
            lc_placement_offset_ms: Math.max(0, parseInt(document.getElementById('lcPlacementOffsetMs')?.value || '100', 10) || 0),
            lc_stop_loss_pct: parseFloat(document.getElementById('lcStopLoss')?.value || '2') / 100,
            lc_take_profit_factor: parseFloat(document.getElementById('lcTakeProfit')?.value || '80') / 100,
            lc_profit_activation: parseFloat(document.getElementById('lcProfitActivation')?.value || '50') / 100,
            lc_profit_lock: parseFloat(document.getElementById('lcProfitLock')?.value || '50') / 100,
            lc_zone_width_pct: parseFloat(document.getElementById('lcZoneWidth')?.value || '50') / 100,
            lc_blackout_s: parseFloat(document.getElementById('lcBlackout')?.value || '3'),
            lc_test_mode: document.getElementById('lcTestMode')?.checked || false,
            lc_test_drop_multiple: parseFloat(document.getElementById('lcTestDropMultiple')?.value || '1'),
            lc_history_source: document.getElementById('lcHistorySource')?.value || 'symbol',
        };
    },

    _getL1Payload() {
        return {
            lc_ladder_count: 3,
            lc_ladder_weights: [0.2, 0.3, 0.5],
            lc_placement_offset_ms: Math.max(0, parseInt(document.getElementById('lcPlacementOffsetMs')?.value || '100', 10) || 100),
            lc_stop_loss_pct: 0.01,
            lc_take_profit_factor: 0.8,
            lc_profit_activation: 0.0,
            lc_profit_lock: 0.0,
            lc_zone_width_pct: 0.8,
            lc_blackout_s: 1.0,
            lc_test_mode: document.getElementById('lcTestMode')?.checked || false,
            lc_test_drop_multiple: parseFloat(document.getElementById('lcTestDropMultiple')?.value || '1'),
            lc_history_source: 'all',
            lc_heatmap_threshold: 8.0,
            lc_management_timeout_s: 3.0,
        };
    },

    _getWallPayload() {
        return {
            wall_baseline_seconds: parseFloat(document.getElementById('wallBaselineSeconds')?.value || '20'),
            wall_entry_window_ms: parseInt(document.getElementById('wallEntryWindowMs')?.value || '250', 10),
            wall_danger_window_seconds: parseFloat(document.getElementById('wallDangerWindowSeconds')?.value || '2'),
            wall_position_timeout_seconds: parseFloat(document.getElementById('wallPositionTimeoutSeconds')?.value || '15'),
            wall_baseline_band_pct: parseFloat(document.getElementById('wallBaselineBandPct')?.value || '1'),
            wall_min_bid_multiplier: parseFloat(document.getElementById('wallMinBidMultiplier')?.value || '2.5'),
            wall_ioc_offset_pct: parseFloat(document.getElementById('wallIocOffsetPct')?.value || '0.03'),
            wall_min_drop_pct: 0.0,
            wall_sdk_mode: document.getElementById('wallSdkMode')?.value || 'log_only',
        };
    },

    _getSdkPayload() {
        return {
            sdk_mode: document.getElementById('sdkMode')?.value || 'primary',
            sdk_prewarm_seconds: parseFloat(document.getElementById('sdkPrewarmSeconds')?.value || '180'),
            sdk_entry_window_ms: parseInt(document.getElementById('sdkEntryWindowMs')?.value || '5000', 10),
            sdk_max_holding_ms: parseInt(document.getElementById('sdkMaxHoldingMs')?.value || '5000', 10),
            sdk_min_confidence: parseFloat(document.getElementById('sdkMinConfidence')?.value || '0.30'),
            sdk_flow_window_ms: parseInt(document.getElementById('sdkFlowWindowMs')?.value || '150', 10),
            sdk_extrema_window_ms: parseInt(document.getElementById('sdkExtremaWindowMs')?.value || '400', 10),
            sdk_vpin_mid: parseFloat(document.getElementById('sdkVpinMid')?.value || '0.30'),
            sdk_vpin_high: parseFloat(document.getElementById('sdkVpinHigh')?.value || '0.50'),
            sdk_z_floor: parseFloat(document.getElementById('sdkZFloor')?.value || '1.0'),
            sdk_velocity_threshold_aggr: parseFloat(document.getElementById('sdkVelocityAggr')?.value || '0.5'),
            sdk_velocity_threshold_norm: parseFloat(document.getElementById('sdkVelocityNorm')?.value || '1.0'),
            sdk_velocity_threshold_cons: parseFloat(document.getElementById('sdkVelocityCons')?.value || '1.5'),
            sdk_extrema_guard_k: parseFloat(document.getElementById('sdkExtremaGuardK')?.value || '2.0'),
            sdk_rv_scaling_enabled: (document.getElementById('sdkRvScaling')?.value || 'true') === 'true',
            sdk_fixed_bucket_size: parseFloat(document.getElementById('sdkFixedBucketSize')?.value || '10.0'),
        };
    },

    formatLCPrice(value) {
        const num = Number(value);
        if (!Number.isFinite(num) || num <= 0) return '—';
        if (num >= 1000) return num.toFixed(0);
        if (num >= 100) return num.toFixed(2);
        if (num >= 1) return num.toFixed(3);
        if (num >= 0.1) return num.toFixed(5);
        if (num >= 0.01) return num.toFixed(6);
        return num.toFixed(8);
    },

    formatLCFlushZone(data) {
        const top = Number(data.flush_zone_top);
        const bottom = Number(data.flush_zone_bottom);
        if (Number.isFinite(top) && Number.isFinite(bottom) && top > 0 && bottom > 0) {
            return `${this.formatLCPrice(top)} - ${this.formatLCPrice(bottom)}`;
        }
        return data.flush_zone || '—';
    },

    updateLCAnalysis(data) {
        const set = (id, val) => {
            const el = document.getElementById(id);
            if (el) el.textContent = val;
        };
        const setCls = (id, cls) => {
            const el = document.getElementById(id);
            if (el) el.className = `lc-analysis-value ${cls}`;
        };

        set('lcEventCount', `${data.event_count || 0} (${data.confidence || 'none'})`);
        setCls('lcEventCount', `confidence-${data.confidence || 'none'}`);
        set('lcMedianDrop', data.median_drop ? `${data.median_drop.toFixed(2)}× funding` : '—');
        set('lcMedianRebound', data.median_rebound ? `${data.median_rebound.toFixed(2)}× drop` : '—');
        set('lcFlushZone', this.formatLCFlushZone(data));
        set('lcHeatmapScore', data.heatmap_quality ? `${data.heatmap_quality}${Number.isFinite(Number(data.heatmap_score)) ? ` (${Number(data.heatmap_score).toFixed(1)})` : ''}` : '—');

        const decision = data.decision || 'unknown';
        set('lcDecision', decision.toUpperCase());
        const decCls = decision === 'trade' ? 'decision-trade'
            : decision === 'skip' ? 'decision-skip'
            : decision === 'forced' ? 'decision-forced' : '';
        setCls('lcDecision', decCls);
    },
};
