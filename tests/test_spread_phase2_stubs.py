import asyncio

from storage.crypto import KeyVault
from storage.database import Database
from storage.spread_models import SpreadTradeProfile
from storage.spread_repository import SpreadRepository
from core.spread_monitor import SpreadMonitor
from core.spread_symbol_matcher import SpreadSymbolMatcher
from core.spread_event_tracker import SpreadEventTracker
from core.spread_aggregator import SpreadAggregator


class _FakeProvider:
    async def load_symbols(self) -> list[dict]:
        return []

    async def fetch_all_snapshots(self) -> dict[str, dict]:
        return {}


def test_spread_repository_persists_trade_profile_phase2_stub_fields(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-phase2.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        try:
            profile = SpreadTradeProfile(
                canonical_symbol="BTCUSDT",
                preferred_direction="LONG_BINANCE_SHORT_BYBIT",
                notional_usdt=2500.0,
                open_threshold_pct=0.85,
                close_threshold_pct=0.15,
                max_hold_minutes=90,
                execution_status="STUB",
            )

            await repo.upsert_trade_profile(profile)
            stored = await repo.get_trade_profile("BTCUSDT")
        finally:
            await db.close()

        assert stored is not None
        assert stored.canonical_symbol == "BTCUSDT"
        assert stored.preferred_direction == "LONG_BINANCE_SHORT_BYBIT"
        assert stored.notional_usdt == 2500.0
        assert stored.open_threshold_pct == 0.85
        assert stored.close_threshold_pct == 0.15
        assert stored.max_hold_minutes == 90
        assert stored.execution_status == "STUB"

    asyncio.run(scenario())


def test_spread_monitor_exposes_phase2_trade_profile_in_symbol_details(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-phase2-monitor.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        monitor = SpreadMonitor(
            repository=repo,
            matcher=SpreadSymbolMatcher(),
            tracker=SpreadEventTracker(),
            aggregator=SpreadAggregator(timeframes=("1m", "5m")),
            binance_provider=_FakeProvider(),
            bybit_provider=_FakeProvider(),
            threshold_pct=0.6,
            poll_interval_seconds=0.0,
        )
        try:
            await repo.upsert_trade_profile(
                SpreadTradeProfile(
                    canonical_symbol="ETHUSDT",
                    preferred_direction="LONG_BYBIT_SHORT_BINANCE",
                    notional_usdt=1500.0,
                    open_threshold_pct=0.9,
                    close_threshold_pct=0.25,
                    max_hold_minutes=60,
                    execution_status="STUB",
                )
            )

            details = await monitor.get_symbol_details("ETHUSDT", timeframe="5m")
        finally:
            await db.close()

        assert details["canonical_symbol"] == "ETHUSDT"
        assert details["raw_spread_pct"] is None
        assert details["trade_profile"]["preferred_direction"] == "LONG_BYBIT_SHORT_BINANCE"
        assert details["trade_profile"]["notional_usdt"] == 1500.0
        assert details["trade_profile"]["execution_status"] == "STUB"

    asyncio.run(scenario())
