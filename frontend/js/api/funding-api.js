const FundingApi = {
    get_funding() {
        WS.send('get_funding');
    },

    set_threshold(threshold) {
        WS.send('set_threshold', { threshold });
    },

    refresh_funding() {
        WS.send('refresh_funding');
    },
};
