const SpreadState = {
    resetChartWindowState(scanner) {
        scanner.chartPayload = null;
        scanner.latestDetails = null;
        scanner.oldestLoadedFrom = null;
        scanner.latestLoadedTo = null;
        scanner.loadingOlderWindow = false;
        scanner.isChartLive = true;
        scanner.liveExecViewPinned = false;
    },
};
