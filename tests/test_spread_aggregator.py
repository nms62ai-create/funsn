from datetime import datetime, timezone

from backend.core.spread_aggregator import SpreadAggregator
from backend.storage.spread_models import SpreadSnapshot


def test_spread_aggregator_groups_snapshots_into_timeframe_buckets():
    aggregator = SpreadAggregator(timeframes=("1m", "5m"))

    first = SpreadSnapshot(
        canonical_symbol="BTCUSDT",
        timestamp=datetime(2026, 4, 13, 12, 0, 10, tzinfo=timezone.utc),
        binance_symbol="BTCUSDT",
        bybit_symbol="BTCUSDT",
        binance_last=65000.0,
        bybit_last=65420.0,
        binance_bid=64995.0,
        binance_ask=65005.0,
        bybit_bid=65415.0,
        bybit_ask=65425.0,
        raw_spread_abs=420.0,
        raw_spread_pct=0.64,
        exec_long_binance_short_bybit_pct=0.58,
        exec_long_bybit_short_binance_pct=-0.71,
    )
    second = SpreadSnapshot(
        canonical_symbol="BTCUSDT",
        timestamp=datetime(2026, 4, 13, 12, 0, 50, tzinfo=timezone.utc),
        binance_symbol="BTCUSDT",
        bybit_symbol="BTCUSDT",
        binance_last=65020.0,
        bybit_last=65410.0,
        binance_bid=65015.0,
        binance_ask=65025.0,
        bybit_bid=65405.0,
        bybit_ask=65415.0,
        raw_spread_abs=390.0,
        raw_spread_pct=0.60,
        exec_long_binance_short_bybit_pct=0.55,
        exec_long_bybit_short_binance_pct=-0.66,
    )

    candles = aggregator.add_snapshot(first)
    candles = aggregator.add_snapshot(second)

    one_minute = candles["1m"]
    five_minute = candles["5m"]

    assert one_minute.bucket_start_ts == datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc)
    assert one_minute.raw_spread_pct_open == 0.64
    assert one_minute.raw_spread_pct_close == 0.60
    assert one_minute.raw_spread_pct_high == 0.64
    assert one_minute.raw_spread_pct_low == 0.60
    assert one_minute.sample_count == 2

    assert five_minute.bucket_start_ts == datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc)
    assert five_minute.sample_count == 2
