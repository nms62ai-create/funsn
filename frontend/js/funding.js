/**
 * Funding tab - displays and sorts funding rate table.
 */

const Funding = {
    rates: [],
    sortField: 'rate',
    sortAsc: true,
    countdownTimer: null,
    exchangeSymbolLinks: {
        binance: (symbol) => `https://www.binance.com/en/futures/${encodeURIComponent(symbol)}?ref=CPA_00EPFB8L0J`,
        bybit: (symbol) => `https://www.bybit.com/trade/usdt/${encodeURIComponent(symbol)}`,
        gate: (symbol) => `https://www.gate.io/futures_trade/USDT/${encodeURIComponent(symbol)}`,
        mexc: (symbol) => `https://futures.mexc.com/exchange/${encodeURIComponent(symbol)}?type=linear_swap`,
        okx: (symbol) => `https://www.okx.com/trade-swap/${encodeURIComponent(symbol.toUpperCase().replace('USDT', '-USDT-SWAP'))}`,
    },

    init() {
        WS.on('funding_update', (data) => {
            this.rates = data.rates || [];
            this.render();
        });

        WS.on('init', (data) => {
            if (data.funding) {
                this.rates = data.funding.rates || [];
                const threshold = data.funding.threshold || -0.004;
                const input = document.getElementById('thresholdInput');
                if (input) {
                    input.value = (threshold * 100).toFixed(1);
                }
                this.render();
            }
        });

        document.querySelectorAll('#fundingTable th[data-sort]').forEach((th) => {
            th.addEventListener('click', () => {
                const field = th.dataset.sort;
                if (this.sortField === field) {
                    this.sortAsc = !this.sortAsc;
                } else {
                    this.sortField = field;
                    this.sortAsc = true;
                }
                this.render();
            });
        });

        const applyBtn = document.getElementById('btnApplyThreshold');
        if (applyBtn) {
            applyBtn.addEventListener('click', () => {
                const input = document.getElementById('thresholdInput');
                const val = input ? parseFloat(input.value) : NaN;
                if (!Number.isNaN(val)) {
                    FundingApi.set_threshold(val / 100);
                }
            });
        }

        const refreshBtn = document.getElementById('btnRefreshFunding');
        if (refreshBtn) {
            refreshBtn.addEventListener('click', () => {
                FundingApi.refresh_funding();
            });
        }

        if (!this.countdownTimer) {
            this.countdownTimer = setInterval(() => {
                if (this.rates.length > 0) {
                    this.render();
                }
            }, 15000);
        }
    },

    load() {
        FundingApi.get_funding();
    },

    render() {
        const tbody = document.getElementById('fundingTableBody');
        const countEl = document.getElementById('fundingCount');
        if (!tbody) {
            return;
        }

        const sorted = [...this.rates].sort((a, b) => {
            let va;
            let vb;
            if (this.sortField === 'time_to_funding') {
                va = this.getRemainingMinutes(a.next_funding_time);
                vb = this.getRemainingMinutes(b.next_funding_time);
            } else {
                va = a[this.sortField];
                vb = b[this.sortField];
            }

            if (typeof va === 'string') va = va.toLowerCase();
            if (typeof vb === 'string') vb = vb.toLowerCase();

            if (va < vb) return this.sortAsc ? -1 : 1;
            if (va > vb) return this.sortAsc ? 1 : -1;
            return 0;
        });

        document.querySelectorAll('#fundingTable th[data-sort]').forEach((th) => {
            th.classList.remove('sorted-asc', 'sorted-desc');
            if (th.dataset.sort === this.sortField) {
                th.classList.add(this.sortAsc ? 'sorted-asc' : 'sorted-desc');
            }
        });

        if (sorted.length === 0) {
            tbody.innerHTML = `<tr><td colspan="6" class="empty-state">
                <span class="empty-state-icon">📉</span>
                Нет инструментов с отрицательным фандингом выше порога
            </td></tr>`;
            if (countEl) {
                countEl.textContent = '0 инструментов';
            }
            return;
        }

        tbody.innerHTML = sorted.map((r) => {
            const ratePercent = (r.rate * 100).toFixed(4);
            const rateClass = r.rate <= -0.01
                ? 'rate-extreme'
                : r.rate <= -0.005
                    ? 'rate-high'
                    : 'rate-normal';
            const tradeUrl = this.getSymbolUrl(r.exchange, r.symbol);

            const nextTime = r.next_funding_time
                ? new Date(r.next_funding_time).toISOString().substring(11, 19)
                : '-';
            const countdown = this.formatCountdown(r.next_funding_time);

            const markPrice = r.mark_price
                ? r.mark_price.toLocaleString('en-US', {
                    minimumFractionDigits: 2,
                    maximumFractionDigits: 6,
                })
                : '-';

            const rateCell = tradeUrl
                ? `<a href="${tradeUrl}" target="_blank" rel="noopener noreferrer">${ratePercent}%</a>`
                : `${ratePercent}%`;

            return `<tr>
                <td><strong>${r.symbol}</strong></td>
                <td>${r.exchange}</td>
                <td class="${rateClass}">${rateCell}</td>
                <td>${nextTime} UTC</td>
                <td>${countdown}</td>
                <td>${markPrice}</td>
            </tr>`;
        }).join('');

        if (countEl) {
            countEl.textContent = `${sorted.length} инструмент${sorted.length === 1 ? '' : 'ов'}`;
        }
    },

    getSymbolUrl(exchange, symbol) {
        const key = String(exchange || '').toLowerCase();
        const urlBuilder = this.exchangeSymbolLinks[key];
        if (!urlBuilder || !symbol) return '';
        return urlBuilder(symbol);
    },

    getRemainingMinutes(nextFundingTime) {
        if (!nextFundingTime) return Number.POSITIVE_INFINITY;
        const diffMs = Math.max(0, Number(nextFundingTime) - Date.now());
        return Math.floor(diffMs / 60000);
    },

    formatCountdown(nextFundingTime) {
        if (!nextFundingTime) return '-';
        const remainingMinutes = this.getRemainingMinutes(nextFundingTime);
        const hours = Math.floor(remainingMinutes / 60);
        const minutes = remainingMinutes % 60;
        return `${String(hours).padStart(2, '0')}:${String(minutes).padStart(2, '0')}`;
    },
};
