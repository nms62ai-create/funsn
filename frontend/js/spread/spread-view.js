const SpreadView = {
    syncToggleButtons(chartToggles) {
        const buttonMap = {
            btnSpreadTogglePrices: chartToggles.prices,
            btnSpreadToggleSpread: chartToggles.spread,
            btnSpreadToggleZScore: chartToggles.zScore,
            btnSpreadToggleStdBands: chartToggles.stdBands,
        };
        Object.entries(buttonMap).forEach(([buttonId, isActive]) => {
            document.getElementById(buttonId)?.classList.toggle('active', Boolean(isActive));
        });
    },

    renderTradeLog(elementId, entries) {
        const log = document.getElementById(elementId);
        if (!log) {
            return;
        }
        log.innerHTML = entries
            .map((entry) => `<div class="spread-trade-log-entry">${entry}</div>`)
            .join('');
    },
};
