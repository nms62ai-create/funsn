from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_spread_modules_exist_for_state_data_chart_and_view():
    assert (ROOT / "frontend" / "js" / "spread" / "spread-state.js").exists()
    assert (ROOT / "frontend" / "js" / "spread" / "spread-data.js").exists()
    assert (ROOT / "frontend" / "js" / "spread" / "spread-chart-controller.js").exists()
    assert (ROOT / "frontend" / "js" / "spread" / "spread-view.js").exists()


def test_spread_scanner_delegates_to_split_modules():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")

    assert "SpreadState" in js
    assert "SpreadData" in js
    assert "SpreadChartController" in js
    assert "SpreadView" in js
