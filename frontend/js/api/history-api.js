const HistoryApi = {
    get_history(payload = { limit: 100, offset: 0 }) {
        WS.send('get_history', payload);
    },
};
