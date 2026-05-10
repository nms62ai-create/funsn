from core.wall_strategy import BybitWallDetector, WallPosition, WallStrategyConfig
from storage.models import OrderBookDepthSnapshot


def _depth(
    bids,
    asks,
    *,
    timestamp: int = 1000,
    symbol: str = "BTCUSDT",
) -> OrderBookDepthSnapshot:
    return OrderBookDepthSnapshot(
        symbol=symbol,
        bids=bids,
        asks=asks,
        timestamp=timestamp,
        depth=50,
    )


def test_baseline_averages_bid_levels_in_band():
    detector = BybitWallDetector(WallStrategyConfig(baseline_band_pct=1.0))

    detector.add_baseline_snapshot(_depth(
        bids=[(99.8, 10.0), (99.2, 20.0), (98.5, 100.0)],
        asks=[(100.2, 5.0)],
    ))
    detector.add_baseline_snapshot(_depth(
        bids=[(99.7, 30.0), (99.1, 40.0), (98.0, 200.0)],
        asks=[(100.3, 5.0)],
    ))

    baseline = detector.baseline

    assert baseline.level_count == 4
    assert baseline.average_bid_level_size == 25.0


def test_baseline_averages_ask_levels_in_band():
    detector = BybitWallDetector(WallStrategyConfig(baseline_band_pct=1.0))

    detector.add_baseline_snapshot(_depth(
        bids=[(99.8, 10.0)],
        asks=[(100.2, 5.0), (100.8, 15.0), (101.5, 100.0)],
    ))
    detector.add_baseline_snapshot(_depth(
        bids=[(99.7, 10.0)],
        asks=[(100.3, 25.0), (100.9, 35.0), (102.0, 200.0)],
    ))

    assert detector.baseline.ask_level_count == 4
    assert detector.baseline.average_ask_level_size == 20.0


def test_entry_requires_lower_wall_above_multiplier():
    detector = BybitWallDetector(WallStrategyConfig(
        baseline_band_pct=1.0,
        min_bid_multiplier=2.5,
        max_depth_age_ms=250,
    ))
    detector.add_baseline_snapshot(_depth(
        bids=[(99.8, 10.0), (99.4, 10.0)],
        asks=[(100.2, 1.0)],
    ))

    signal = detector.detect_entry(
        _depth(
            bids=[(99.7, 24.0), (99.5, 25.0), (99.3, 10.0)],
            asks=[(100.1, 1.0)],
            timestamp=1100,
        ),
        now_ms=1110,
        entry_price=100.1,
        funding_rate=0.01,
        tick_size=0.01,
    )

    assert signal.should_enter is True
    assert signal.lower_wall_price == 99.5
    assert signal.lower_wall_size == 25.0
    assert signal.multiplier == 2.5


def test_entry_rejects_stale_depth():
    detector = BybitWallDetector(WallStrategyConfig(max_depth_age_ms=100))
    detector.add_baseline_snapshot(_depth(
        bids=[(99.8, 10.0)],
        asks=[(100.2, 1.0)],
        timestamp=1000,
    ))

    signal = detector.detect_entry(
        _depth(
            bids=[(99.5, 100.0)],
            asks=[(100.1, 1.0)],
            timestamp=1000,
        ),
        now_ms=1200,
        entry_price=100.1,
        funding_rate=0.01,
        tick_size=0.01,
    )

    assert signal.should_enter is False
    assert signal.reason == "stale_depth"


def test_stop_is_behind_wall_and_capped_by_funding_rate():
    detector = BybitWallDetector(WallStrategyConfig(min_bid_multiplier=2.5))
    detector.add_baseline_snapshot(_depth(
        bids=[(99.8, 10.0)],
        asks=[(100.2, 1.0)],
    ))

    signal = detector.detect_entry(
        _depth(
            bids=[(99.05, 30.0)],
            asks=[(100.1, 1.0)],
            timestamp=1100,
        ),
        now_ms=1100,
        entry_price=100.0,
        funding_rate=0.01,
        tick_size=0.1,
    )

    assert signal.should_enter is True
    assert signal.stop_price == 99.0
    assert signal.stop_price < signal.lower_wall_price


def test_exit_when_lower_wall_disappears():
    detector = BybitWallDetector(WallStrategyConfig(min_bid_multiplier=2.5))
    detector.add_baseline_snapshot(_depth(
        bids=[(99.8, 10.0)],
        asks=[(100.2, 1.0)],
    ))
    position = WallPosition(
        lower_wall_price=99.5,
        baseline_size=10.0,
        entry_price=100.0,
        stop_price=99.0,
    )

    exit_signal = detector.detect_exit(
        _depth(
            bids=[(99.5, 12.0), (99.4, 40.0)],
            asks=[(100.1, 1.0)],
            timestamp=1200,
        ),
        position=position,
    )

    assert exit_signal.should_exit is True
    assert exit_signal.reason == "lower_wall_gone"


def test_exit_on_flow_danger_reason():
    detector = BybitWallDetector(WallStrategyConfig())
    position = WallPosition(
        lower_wall_price=99.5,
        baseline_size=10.0,
        entry_price=100.0,
        stop_price=99.0,
    )

    exit_signal = detector.detect_exit(
        _depth(
            bids=[(99.5, 100.0)],
            asks=[(100.1, 1.0)],
            timestamp=1200,
        ),
        position=position,
        flow_danger_reason="sdk_aggressive_down",
    )

    assert exit_signal.should_exit is True
    assert exit_signal.reason == "sdk_aggressive_down"


def test_detect_take_profit_uses_nearest_large_upper_wall():
    detector = BybitWallDetector(WallStrategyConfig(
        baseline_band_pct=1.0,
        min_bid_multiplier=2.5,
        max_depth_age_ms=250,
    ))
    detector.add_baseline_snapshot(_depth(
        bids=[(99.8, 10.0)],
        asks=[(100.2, 10.0), (100.6, 10.0)],
    ))

    signal = detector.detect_take_profit(
        _depth(
            bids=[(100.0, 1.0)],
            asks=[(100.2, 20.0), (100.4, 30.0), (100.7, 100.0)],
            timestamp=1200,
        ),
        now_ms=1210,
        entry_price=100.1,
        tick_size=0.01,
    )

    assert signal.should_place is True
    assert signal.upper_wall_price == 100.4
    assert signal.take_profit_price == 100.39
    assert signal.multiplier == 3.0
