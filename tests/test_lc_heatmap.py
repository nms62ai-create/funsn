import pytest

from core.lc_heatmap import HeatmapAnalyzer, LocalOrderbook


def test_local_orderbook_reloads_on_sequence_break():
    book = LocalOrderbook()
    book.apply_snapshot(
        bids=[("100.0", "2.0")],
        asks=[("100.5", "1.5")],
        last_update_id=50,
    )

    assert book.apply_diff({"pu": 10, "u": 11, "b": [], "a": []}) is False


def test_local_orderbook_updates_bid_and_ask_levels_from_diff():
    book = LocalOrderbook()
    book.apply_snapshot(
        bids=[("100.0", "2.0"), ("99.5", "1.0")],
        asks=[("100.5", "1.5"), ("101.0", "2.5")],
        last_update_id=50,
    )

    applied = book.apply_diff({
        "pu": 50,
        "u": 51,
        "b": [["100.0", "0"], ["99.0", "3.0"]],
        "a": [["100.5", "2.0"]],
    })

    assert applied is True
    assert book.last_update_id == 51
    assert 100.0 not in book.bids
    assert book.bids[99.0] == 3.0
    assert book.asks[100.5] == 2.0


def test_local_orderbook_accepts_bridging_event_covering_snapshot_boundary():
    book = LocalOrderbook()
    book.apply_snapshot(
        bids=[("100.0", "2.0")],
        asks=[("100.5", "1.5")],
        last_update_id=50,
    )

    applied = book.apply_diff({
        "U": 51,
        "u": 52,
        "pu": 49,
        "b": [["99.9", "3.0"]],
        "a": [],
    })

    assert applied is True
    assert book.last_update_id == 52
    assert book.bids[99.9] == 3.0


def test_heatmap_scores_persistent_bid_cluster_above_background():
    book = LocalOrderbook()
    book.apply_snapshot(
        bids=[
            ("99.8", "5.0"),
            ("99.4", "7.0"),
            ("98.6", "12.0"),
            ("98.4", "65.0"),
            ("98.3", "60.0"),
            ("98.2", "55.0"),
            ("97.8", "9.0"),
        ],
        asks=[("100.1", "4.0"), ("100.2", "4.0")],
        last_update_id=100,
    )

    analyzer = HeatmapAnalyzer(bucket_size_pct=0.002, persistence_window=4)
    for _ in range(4):
        analyzer.update(book, reference_price=100.0, funding_rate=-0.02)

    zone = analyzer.best_zone()

    assert zone is not None
    assert zone["quality"] == "strong"
    assert zone["price_top"] == pytest.approx(98.4)
    assert zone["price_bottom"] == pytest.approx(98.2)
    assert zone["score"] > 0
    assert zone["persistence"] == pytest.approx(1.0)
