/**
 * Main application — tab routing, UTC clock, initialization.
 */

const App = {
    currentTab: 'funding',

    init() {
        // Check auth
        const token = localStorage.getItem('token');
        if (!token) {
            window.location.href = '/login.html';
            return;
        }

        // ─── Tab Navigation ─────────────────────────
        document.querySelectorAll('.tab-btn').forEach(btn => {
            btn.addEventListener('click', () => {
                this.switchTab(btn.dataset.tab);
            });
        });

        // ─── Logout ─────────────────────────────────
        document.getElementById('btnLogout')?.addEventListener('click', () => {
            localStorage.removeItem('token');
            localStorage.removeItem('username');
            document.cookie = 'token=; Max-Age=0; path=/';
            window.location.href = '/login.html';
        });

        // ─── Initialize modules ─────────────────────
        Funding.init();
        SpreadScanner.init();
        SpreadHistory.init();
        Trading.init();
        History.init();
        Settings.init();

        // ─── Connect WebSocket ──────────────────────
        WS.connect();

        // ─── UTC Clock ──────────────────────────────
        this.startClock();

        // ─── Load data on tab switch ────────────────
        this.switchTab('funding');
    },

    switchTab(tabName) {
        this.currentTab = tabName;

        // Update nav buttons
        document.querySelectorAll('.tab-btn').forEach(btn => {
            btn.classList.toggle('active', btn.dataset.tab === tabName);
        });

        // Update panels
        document.querySelectorAll('.tab-panel').forEach(panel => {
            const panelTab = panel.id.replace('panel', '').toLowerCase();
            panel.classList.toggle('active', panelTab === tabName);
        });

        // Load data for the tab
        switch (tabName) {
            case 'funding':
                if (WS.connected) {
                    Funding.load();
                }
                break;
            case 'spread':
                SpreadScanner.load();
                break;
            case 'spreadhistory':
                SpreadHistory.load();
                break;
            case 'history':
                History.load();
                break;
            case 'settings':
                Settings.load();
                break;
        }
    },

    startClock() {
        const update = () => {
            const now = new Date();
            const utc = now.toISOString().substring(11, 23);
            const el = document.getElementById('utcClock');
            if (el) el.textContent = `UTC: ${utc}`;
        };
        update();
        setInterval(update, 100); // Update every 100ms for precision
    }
};

// ─── Boot ────────────────────────────────────────────────
document.addEventListener('DOMContentLoaded', () => {
    App.init();
});
