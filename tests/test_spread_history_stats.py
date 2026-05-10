import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from core.spread_aggregator import SpreadAggregator
from core.spread_event_tracker import SpreadEventTracker
from core.spread_monitor import SpreadMonitor
from core.spread_symbol_matcher import SpreadSymbolMatcher
from storage.crypto import KeyVault
from storage.database import Database
from storage.spread_models import SpreadCandle, SpreadSignalState
from storage.spread_repository import SpreadRepository


class _FakeProvider:
    def __init__(self, symbols: list[dict], snapshots: dict[str, dict]):
        self._symbols = symbols
        self._snapshots = snapshots

    async def load_symbols(self) -> list[dict]:
        return list(self._symbols)

    async def fetch_all_snapshots(self) -> dict[str, dict]:
        return dict(self._snapshots)


def _build_monitor(repo: SpreadRepository) -> SpreadMonitor:
    binance_provider = _FakeProvider(
        symbols=[
            {
                "symbol": "BTCUSDT",
                "base_asset": "BTC",
                "quote_asset": "USDT",
                "contract_type": "PERPETUAL",
                "status": "TRADING",
            },
        ],
        snapshots={
            "BTCUSDT": {
                "last": 65000.0,
                "bid": 64995.0,
                "ask": 65005.0,
                "funding_rate": -0.0012,
            },
        },
    )
    bybit_provider = _FakeProvider(
        symbols=[
            {
                "symbol": "BTCUSDT",
                "base_asset": "BTC",
                "quote_asset": "USDT",
                "contract_type": "PERPETUAL",
                "status": "Trading",
            },
        ],
        snapshots={
            "BTCUSDT": {
                "last": 65420.0,
                "bid": 65415.0,
                "ask": 65425.0,
                "funding_rate": -0.0008,
            },
        },
    )
    return SpreadMonitor(
        repository=repo,
        matcher=SpreadSymbolMatcher(),
        tracker=SpreadEventTracker(),
        aggregator=SpreadAggregator(timeframes=("1m",)),
        binance_provider=binance_provider,
        bybit_provider=bybit_provider,
        threshold_pct=0.6,
        poll_interval_seconds=0.0,
    )


def test_history_stats_include_zscore_period_range_and_convergence_metrics(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-history.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        monitor = _build_monitor(repo)
        try:
            await monitor.start()
            await monitor.refresh_once(datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc))

            base_time = datetime(2026, 4, 13, 10, 0, tzinfo=timezone.utc)
            await repo.upsert_candles(
                [
                    SpreadCandle(
                        canonical_symbol="BTCUSDT",
                        timeframe="5m",
                        bucket_start_ts=base_time + timedelta(minutes=index * 5),
                        raw_spread_pct_open=close_value - 0.05,
                        raw_spread_pct_high=high_value,
                        raw_spread_pct_low=low_value,
                        raw_spread_pct_close=close_value,
                        sample_count=6,
                    )
                    for index, (close_value, low_value, high_value) in enumerate(
                        [
                            (0.8, 0.7, 0.9),
                            (1.0, 0.9, 1.1),
                            (1.2, 1.0, 1.3),
                            (1.4, 1.2, 1.5),
                            (1.6, 1.4, 1.75),
                        ]
                    )
                ]
            )
            for offset_seconds, mode, convergence_seconds in (
                (0, "threshold", 75),
                (300, "threshold", 105),
                (600, "near_zero", 120),
            ):
                started_at = base_time + timedelta(seconds=offset_seconds)
                await repo.save_event(
                    SpreadSignalState(
                        canonical_symbol="BTCUSDT",
                        spread_type="executable",
                        direction="LONG_BINANCE_SHORT_BYBIT",
                        threshold_pct=0.6,
                        started_at=started_at,
                        qualified_at=started_at + timedelta(seconds=60),
                        last_seen_at=started_at + timedelta(seconds=convergence_seconds),
                        ended_at=started_at + timedelta(seconds=convergence_seconds),
                        latest_spread_pct=0.12,
                        peak_spread_pct=1.8,
                        duration_seconds=convergence_seconds,
                        is_active=False,
                        convergence_mode=mode,
                        converged_at=started_at + timedelta(seconds=convergence_seconds),
                        convergence_seconds=convergence_seconds,
                    )
                )

            history = await monitor.get_history("BTCUSDT", "5m", limit=50)
            details = await monitor.get_symbol_details("BTCUSDT", timeframe="5m")
        finally:
            await monitor.stop()
            await db.close()

        assert len(history["candles"]) == 5
        assert history["stats"]["sample_count"] == 5
        assert history["stats"]["has_sufficient_history"] is True
        assert history["stats"]["latest_raw_spread_pct"] == pytest.approx(1.6)
        assert history["stats"]["average_raw_spread_pct"] == pytest.approx(1.2)
        assert history["stats"]["period_min_raw_spread_pct"] == pytest.approx(0.7)
        assert history["stats"]["period_max_raw_spread_pct"] == pytest.approx(1.75)
        assert history["stats"]["z_score"] == pytest.approx(1.41421356)
        assert history["stats"]["threshold_convergence_samples"] == 2
        assert history["stats"]["near_zero_convergence_samples"] == 1
        assert history["stats"]["average_threshold_convergence_seconds"] == pytest.approx(90.0)
        assert history["stats"]["average_near_zero_convergence_seconds"] == pytest.approx(120.0)
        assert details["analytics"] == history["stats"]
        assert details["analytics"]["timeframe"] == "5m"
        assert details["raw_spread_pct"] is not None

    asyncio.run(scenario())


def test_history_stats_handle_insufficient_history_and_history_only_details(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-insufficient.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        monitor = _build_monitor(repo)
        try:
            await monitor.start()
            base_time = datetime(2026, 4, 13, 14, 0, tzinfo=timezone.utc)
            await repo.upsert_candles(
                [
                    SpreadCandle(
                        canonical_symbol="ETHUSDT",
                        timeframe="1m",
                        bucket_start_ts=base_time,
                        raw_spread_pct_open=0.58,
                        raw_spread_pct_high=0.65,
                        raw_spread_pct_low=0.55,
                        raw_spread_pct_close=0.6,
                        sample_count=4,
                    )
                ]
            )

            history = await monitor.get_history("ETHUSDT", "1m", limit=20)
            details = await monitor.get_symbol_details("ETHUSDT", timeframe="1m")
        finally:
            await monitor.stop()
            await db.close()

        assert history["stats"]["sample_count"] == 1
        assert history["stats"]["has_sufficient_history"] is False
        assert history["stats"]["z_score"] is None
        assert history["stats"]["period_min_raw_spread_pct"] == pytest.approx(0.55)
        assert history["stats"]["period_max_raw_spread_pct"] == pytest.approx(0.65)
        assert history["stats"]["average_threshold_convergence_seconds"] is None
        assert history["stats"]["average_near_zero_convergence_seconds"] is None
        assert details["raw_spread_pct"] is None
        assert details["analytics"] == history["stats"]

    asyncio.run(scenario())
