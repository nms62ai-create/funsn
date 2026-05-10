const SpreadApi = {
    get_spread_overview() {
        return WS.request('get_spread_overview');
    },

    get_spread_settings() {
        return WS.request('get_spread_settings');
    },

    set_spread_threshold(threshold) {
        return WS.request('set_spread_threshold', { threshold });
    },

    start_spread_scanner() {
        return WS.request('start_spread_scanner');
    },

    stop_spread_scanner() {
        return WS.request('stop_spread_scanner');
    },

    connect_spread_ws(canonicalSymbol) {
        return WS.request('connect_spread_ws', { canonical_symbol: canonicalSymbol });
    },

    disconnect_spread_ws() {
        return WS.request('disconnect_spread_ws');
    },

    get_spread_chart(payload) {
        return WS.request('get_spread_chart', payload);
    },

    get_spread_symbol_details(payload) {
        return WS.request('get_spread_symbol_details', payload);
    },

    open_spread_position(payload) {
        return WS.request('open_spread_position', payload);
    },

    close_spread_position(positionId, traceContext = {}) {
        return WS.request('close_spread_position', { position_id: positionId, ...traceContext });
    },

    recover_spread_position(positionId) {
        return WS.request('recover_spread_position', { position_id: positionId });
    },

    get_active_spread_positions() {
        return WS.request('get_active_spread_positions');
    },

    get_spread_position_history(limit = 20) {
        return WS.request('get_spread_position_history', { limit });
    },
};
