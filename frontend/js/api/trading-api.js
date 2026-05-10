const TradingApi = {
    create_task(payload) {
        return WS.request('create_task', payload);
    },

    start_task(taskId) {
        return WS.request('start_task', { task_id: taskId });
    },

    stop_task(taskId) {
        return WS.request('stop_task', { task_id: taskId });
    },

    emergency_stop() {
        return WS.request('emergency_stop');
    },
};
