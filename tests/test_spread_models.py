import asyncio
from datetime import datetime, timezone

from storage.crypto import KeyVault
from storage.database import Database
from storage.spread_models import (
    SpreadCandle,
    SpreadSignalState,
    SpreadSnapshot,
    SpreadTradeProfile,
)


def test_spread_snapshot_to_dict_serializes_current_metrics():
    snapshot = SpreadSnapshot(
        canonical_symbol="BTCUSDT",
        timestamp=datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc),
        binance_symbol="BTCUSDT",
        bybit_symbol="BTCUSDT",
        binance_last=65000.0,
        bybit_last=65420.0,
        binance_bid=64995.0,
        binance_ask=65005.0,
        bybit_bid=65415.0,
        bybit_ask=65425.0,
        raw_spread_abs=420.0,
        raw_spread_pct=0.644,
        exec_long_binance_short_bybit_pct=0.58,
        exec_long_bybit_short_binance_pct=-0.71,
        binance_funding=-0.0012,
        bybit_funding=-0.0008,
    )

    payload = snapshot.to_dict()

    assert payload["canonical_symbol"] == "BTCUSDT"
    assert payload["raw_spread_pct"] == 0.644
    assert payload["exec_long_binance_short_bybit_pct"] == 0.58
    assert payload["exec_long_bybit_short_binance_pct"] == -0.71
    assert payload["timestamp"] == "2026-04-13T12:00:00+00:00"


def test_spread_phase2_stub_profile_and_signal_state_are_serializable():
    state = SpreadSignalState(
        canonical_symbol="ETHUSDT",
        spread_type="executable",
        direction="LONG_BINANCE_SHORT_BYBIT",
        threshold_pct=0.6,
        started_at=datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc),
        qualified_at=datetime(2026, 4, 13, 12, 1, tzinfo=timezone.utc),
        last_seen_at=datetime(2026, 4, 13, 12, 2, tzinfo=timezone.utc),
        latest_spread_pct=0.82,
        peak_spread_pct=0.91,
        duration_seconds=120,
        is_active=True,
    )
    profile = SpreadTradeProfile(
        canonical_symbol="ETHUSDT",
        preferred_direction="LONG_BINANCE_SHORT_BYBIT",
        notional_usdt=1000.0,
        open_threshold_pct=0.8,
        close_threshold_pct=0.2,
        max_hold_minutes=45,
        execution_status="STUB",
    )

    state_payload = state.to_dict()
    profile_payload = profile.to_dict()

    assert state_payload["qualified_at"] == "2026-04-13T12:01:00+00:00"
    assert state_payload["is_active"] is True
    assert profile_payload["canonical_symbol"] == "ETHUSDT"
    assert profile_payload["execution_status"] == "STUB"


def test_spread_candle_serializes_bucket_timestamps_and_sample_count():
    candle = SpreadCandle(
        canonical_symbol="BTCUSDT",
        timeframe="5m",
        bucket_start_ts=datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc),
        raw_spread_pct_open=0.42,
        raw_spread_pct_high=0.71,
        raw_spread_pct_low=0.35,
        raw_spread_pct_close=0.51,
        exec_lb_sb_pct_close=0.46,
        exec_lby_sbn_pct_close=-0.62,
        binance_last_close=65010.0,
        bybit_last_close=65330.0,
        sample_count=3,
    )

    payload = candle.to_dict()

    assert payload["timeframe"] == "5m"
    assert payload["bucket_start_ts"] == "2026-04-13T12:00:00+00:00"
    assert payload["sample_count"] == 3
    assert payload["raw_spread_pct_close"] == 0.51


def test_database_connect_creates_spread_tables(tmp_path):
    async def scenario():
        vault = KeyVault(tmp_path / "master.key")
        db = Database(tmp_path / "spread.db", vault)
        await db.connect()

        cursor = await db._db.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'spread_%' ORDER BY name"
        )
        rows = await cursor.fetchall()
        await db.close()

        assert [row["name"] for row in rows] == [
            "spread_candles",
            "spread_events",
            "spread_symbol_map",
            "spread_trade_profiles",
        ]

    asyncio.run(scenario())
