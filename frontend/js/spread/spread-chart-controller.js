const SpreadChartController = {
    render(scanner) {
        SpreadChart.setLiveState(scanner.isChartLive);
        SpreadChart.setSeriesVisibility(scanner.chartToggles);
        SpreadChart.render(scanner.chartPayload);
    },
};
