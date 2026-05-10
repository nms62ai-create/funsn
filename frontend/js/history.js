/**
 * History tab — displays trade history with stats summary.
 */

const History = {
    trades: [],
    total: 0,

    init() {
        WS.on('history', (data) => {
            this.trades = data.trades || [];
            this.total = data.total || 0;
            this.render();
        });
    },

    load() {
        HistoryApi.get_history({ limit: 100, offset: 0 });
    },

    render() {
        const tbody = document.getElementById('historyTableBody');
        if (!tbody) return;

        // Calculate stats
        let successCount = 0;
        let failedCount = 0;
        let totalPnl = 0;

        this.trades.forEach(t => {
            if (t.status === 'SUCCESS') successCount++;
            else if (t.status === 'FAILED') failedCount++;
            let netPnl = t.pnl != null ? t.pnl : 0;
            if (t.fee != null) netPnl += t.fee;
            if (t.funding_paid != null) netPnl += t.funding_paid;
            if (t.pnl != null || t.fee != null || t.funding_paid != null) totalPnl += netPnl;
        });

        // Update stat cards
        const setEl = (id, val) => {
            const el = document.getElementById(id);
            if (el) el.textContent = val;
        };
        setEl('statTotal', String(this.total));
        setEl('statSuccess', String(successCount));
        setEl('statFailed', String(failedCount));

        const pnlEl = document.getElementById('statPnl');
        if (pnlEl) {
            const pnlStr = (totalPnl >= 0 ? '+' : '') + totalPnl.toFixed(4);
            pnlEl.textContent = pnlStr;
            pnlEl.className = 'stat-value' + (totalPnl >= 0 ? '' : '');
            pnlEl.parentElement.className = totalPnl >= 0
                ? 'stat-card stat-success'
                : 'stat-card stat-danger';
        }

        if (this.trades.length === 0) {
            tbody.innerHTML = `<tr><td colspan="11" class="empty-state">
                <span class="empty-state-icon">📋</span>
                Нет сделок
            </td></tr>`;
            return;
        }

        tbody.innerHTML = this.trades.map(t => {
            const statusBadge = {
                'SUCCESS': '<span class="badge badge-success">✅ Успех</span>',
                'FAILED': '<span class="badge badge-danger">❌ Неудача</span>',
                'PARTIAL': '<span class="badge badge-warning">⚠️ Не доход</span>',
                'NO_TRADE': '<span class="badge" style="background:var(--bg-card); color:var(--text-secondary); border:1px solid var(--border-color)">⏸️ Без сделки</span>'
            }[t.status] || `<span class="badge">${t.status}</span>`;

            const pnl = t.pnl != null
                ? `<span class="${t.pnl >= 0 ? 'pnl-positive' : 'pnl-negative'}">${t.pnl >= 0 ? '+' : ''}${t.pnl.toFixed(4)}</span>`
                : '—';

            const fee = t.fee != null
                ? `<span class="${t.fee >= 0 ? 'pnl-positive' : 'pnl-negative'}">${t.fee >= 0 ? '+' : ''}${t.fee.toFixed(4)}</span>`
                : '—';

            const funding_paid = t.funding_paid != null
                ? `<span class="${t.funding_paid >= 0 ? 'pnl-positive' : 'pnl-negative'}">${t.funding_paid >= 0 ? '+' : ''}${t.funding_paid.toFixed(4)}</span>`
                : '—';

            const time = t.executed_at
                ? new Date(t.executed_at).toLocaleString('ru-RU', {
                    day: '2-digit', month: '2-digit',
                    hour: '2-digit', minute: '2-digit', second: '2-digit'
                  })
                : '—';

            const entry = t.entry_price != null
                ? t.entry_price.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 8 })
                : '—';

            const close = t.close_price != null
                ? t.close_price.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 8 })
                : '—';

            return `<tr>
                <td>${time}</td>
                <td><strong>${t.symbol}</strong></td>
                <td>${t.exchange}</td>
                <td>${entry}</td>
                <td>${close}</td>
                <td>${t.quantity}</td>
                <td>${pnl}</td>
                <td>${fee}</td>
                <td>${funding_paid}</td>
                <td>${statusBadge}</td>
                <td>${t.duration_ms != null ? t.duration_ms : '—'}</td>
            </tr>`;
        }).join('');
    }
};
