const SpreadData = {
    get_spread_overview() {
        return SpreadApi.get_spread_overview();
    },

    get_spread_settings() {
        return SpreadApi.get_spread_settings();
    },

    set_spread_threshold(threshold) {
        return SpreadApi.set_spread_threshold(threshold);
    },

    get_spread_chart(payload) {
        return SpreadApi.get_spread_chart(payload);
    },

    get_spread_symbol_details(payload) {
        return SpreadApi.get_spread_symbol_details(payload);
    },

    start_spread_scanner() {
        return SpreadApi.start_spread_scanner();
    },

    stop_spread_scanner() {
        return SpreadApi.stop_spread_scanner();
    },

    connect_spread_ws(canonicalSymbol) {
        return SpreadApi.connect_spread_ws(canonicalSymbol);
    },

    disconnect_spread_ws() {
        return SpreadApi.disconnect_spread_ws();
    },

    open_spread_position(payload) {
        return SpreadApi.open_spread_position(payload);
    },

    close_spread_position(positionId, traceContext = {}) {
        return SpreadApi.close_spread_position(positionId, traceContext);
    },

    recover_spread_position(positionId) {
        return SpreadApi.recover_spread_position(positionId);
    },

    get_active_spread_positions() {
        return SpreadApi.get_active_spread_positions();
    },

    get_spread_position_history(limit = 20) {
        return SpreadApi.get_spread_position_history(limit);
    },
};
