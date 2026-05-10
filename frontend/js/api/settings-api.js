const SettingsApi = {
    save_api_keys(payload) {
        return WS.request('save_api_keys', payload);
    },

    delete_api_keys(exchange) {
        return WS.request('delete_api_keys', { exchange });
    },

    get_exchanges_status() {
        return WS.request('get_exchanges_status');
    },

    save_telegram(payload) {
        return WS.request('save_telegram', payload);
    },

    test_telegram() {
        return WS.request('test_telegram');
    },

    get_settings() {
        return WS.request('get_settings');
    },

    change_password(payload) {
        return WS.request('change_password', payload);
    },
};
