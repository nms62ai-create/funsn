from datetime import datetime, timedelta, timezone

from backend.core.spread_event_tracker import SpreadEventTracker


def test_spread_event_tracker_qualifies_only_after_60_seconds():
    tracker = SpreadEventTracker()
    started_at = datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc)
    key = ("BTCUSDT", "executable", "LONG_BINANCE_SHORT_BYBIT")

    first = tracker.update(
        key=key,
        spread_pct=0.61,
        threshold_pct=0.6,
        observed_at=started_at,
    )
    second = tracker.update(
        key=key,
        spread_pct=0.65,
        threshold_pct=0.6,
        observed_at=started_at + timedelta(seconds=59),
    )
    third = tracker.update(
        key=key,
        spread_pct=0.72,
        threshold_pct=0.6,
        observed_at=started_at + timedelta(seconds=60),
    )

    assert first.qualified_at is None
    assert second.qualified_at is None
    assert third.qualified_at == started_at + timedelta(seconds=60)
    assert third.duration_seconds == 60


def test_spread_event_tracker_ends_event_when_spread_drops_below_threshold():
    tracker = SpreadEventTracker()
    started_at = datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc)
    key = ("ETHUSDT", "executable", "LONG_BINANCE_SHORT_BYBIT")

    tracker.update(key=key, spread_pct=0.8, threshold_pct=0.6, observed_at=started_at)
    tracker.update(key=key, spread_pct=0.81, threshold_pct=0.6, observed_at=started_at + timedelta(seconds=60))
    ended = tracker.update(key=key, spread_pct=0.4, threshold_pct=0.6, observed_at=started_at + timedelta(seconds=90))

    assert ended.is_active is False
    assert ended.ended_at == started_at + timedelta(seconds=90)
    assert tracker.get_active_events() == []
