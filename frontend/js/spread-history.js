/**
 * Spread History tab — displays closed/error spread positions with summary stats.
 */

const SpreadHistory = {
    items: [],

    init() {
        WS.on('spread_position_history', (data) => {
            this.items = data?.items || [];
            this.render();
        });
    },

    load() {
        SpreadApi.get_spread_position_history(100);
    },

    _setText(id, value) {
        const element = document.getElementById(id);
        if (element) {
            element.textContent = value;
        }
    },

    _formatSignedNumber(value) {
        if (!Number.isFinite(Number(value))) {
            return '—';
        }
        const numeric = Number(value);
        return `${numeric > 0 ? '+' : ''}${numeric.toFixed(2)}`;
    },

    _formatNumber(value, digits = 2) {
        if (!Number.isFinite(Number(value))) {
            return '—';
        }
        return Number(value).toFixed(digits);
    },

    _formatPercent(value) {
        if (!Number.isFinite(Number(value))) {
            return '—';
        }
        const numeric = Number(value);
        return `${numeric > 0 ? '+' : ''}${numeric.toFixed(3)}%`;
    },

    _formatTime(value) {
        if (!value) {
            return '—';
        }
        const parsed = new Date(value);
        if (Number.isNaN(parsed.getTime())) {
            return '—';
        }
        return parsed.toLocaleString('ru-RU', {
            day: '2-digit',
            month: '2-digit',
            hour: '2-digit',
            minute: '2-digit',
            second: '2-digit',
        });
    },

    _statusBadge(status) {
        const normalized = String(status || '').toUpperCase();
        if (normalized === 'CLOSED') {
            return '<span class="badge badge-success">✅ CLOSED</span>';
        }
        if (normalized === 'ERROR') {
            return '<span class="badge badge-danger">❌ ERROR</span>';
        }
        return `<span class="badge">${normalized || '—'}</span>`;
    },

    render() {
        const tbody = document.getElementById('spreadHistoryTableBody');
        if (!tbody) {
            return;
        }

        const total = this.items.length;
        const closed = this.items.filter((item) => String(item?.status || '').toUpperCase() === 'CLOSED').length;
        const error = this.items.filter((item) => String(item?.status || '').toUpperCase() === 'ERROR').length;
        const totalPnl = this.items.reduce((sum, item) => sum + Number(item?.net_pnl || 0), 0);

        this._setText('spreadHistoryStatTotal', String(total));
        this._setText('spreadHistoryStatClosed', String(closed));
        this._setText('spreadHistoryStatError', String(error));
        this._setText('spreadHistoryStatPnl', this._formatSignedNumber(totalPnl));

        if (!this.items.length) {
            tbody.innerHTML = `<tr><td colspan="10" class="empty-state">
                <span class="empty-state-icon">📋</span>
                Нет spread-сделок
            </td></tr>`;
            return;
        }

        tbody.innerHTML = this.items.map((item) => `
            <tr>
                <td>${this._formatTime(item.closed_at)}</td>
                <td>${this._formatTime(item.opened_at)}</td>
                <td><strong>${item.canonical_symbol || '—'}</strong></td>
                <td>${item.direction || '—'}</td>
                <td>${this._statusBadge(item.status)}</td>
                <td>${this._formatNumber(item.entry_notional_usdt, 2)}</td>
                <td>${this._formatPercent(item.entry_spread_pct)}</td>
                <td>${this._formatSignedNumber(item.realized_pnl)}</td>
                <td>${this._formatSignedNumber(item.total_fees)}</td>
                <td>${this._formatSignedNumber(item.net_pnl)}</td>
            </tr>
        `).join('');
    },
};
