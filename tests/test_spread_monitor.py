import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path

from core.spread_aggregator import SpreadAggregator
from core.spread_event_tracker import SpreadEventTracker
from core.spread_metrics import (
    calculate_executable_spread_long_binance_short_bybit_pct,
    calculate_executable_spread_long_bybit_short_binance_pct,
    calculate_raw_spread,
)
from core.spread_monitor import SpreadMonitor
from core.spread_symbol_matcher import SpreadSymbolMatcher
from storage.crypto import KeyVault
from storage.database import Database
from storage.spread_repository import SpreadRepository


def test_spread_monitor_default_poll_interval_is_low_latency():
    config_source = (Path(__file__).resolve().parent.parent / "backend" / "config.py").read_text(encoding="utf-8")

    assert 'SPREAD_MONITOR_INTERVAL_SECONDS = float(os.getenv("SPREAD_MONITOR_INTERVAL_SECONDS", "2.0"))' in config_source


class _FakeProvider:
    def __init__(self, name: str, symbols: list[dict], snapshots: dict[str, dict]):
        self.name = name
        self._symbols = symbols
        self._snapshots = snapshots
        self.fetch_calls = 0
        self.fetch_event = asyncio.Event()

    async def load_symbols(self) -> list[dict]:
        return list(self._symbols)

    async def fetch_all_snapshots(self) -> dict[str, dict]:
        self.fetch_calls += 1
        self.fetch_event.set()
        return dict(self._snapshots)


def test_spread_monitor_builds_qualified_overview_and_persists_history(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        binance_provider = _FakeProvider(
            "binance",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "TRADING"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65000.0, "bid": 64995.0, "ask": 65005.0, "funding_rate": -0.0012},
            },
        )
        bybit_provider = _FakeProvider(
            "bybit",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "Trading"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65420.0, "bid": 65415.0, "ask": 65425.0, "funding_rate": -0.0008},
            },
        )

        monitor = SpreadMonitor(
            repository=repo,
            matcher=SpreadSymbolMatcher(),
            tracker=SpreadEventTracker(),
            aggregator=SpreadAggregator(timeframes=("1m", "5m")),
            binance_provider=binance_provider,
            bybit_provider=bybit_provider,
            threshold_pct=0.6,
            poll_interval_seconds=0.0,
        )

        await monitor.start()

        first_time = datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc)
        second_time = first_time + timedelta(seconds=61)

        await monitor.refresh_once(observed_at=first_time)
        overview_before = await monitor.get_overview()

        await monitor.refresh_once(observed_at=second_time)
        overview_after = await monitor.get_overview()
        candles = await repo.get_candles("BTCUSDT", "1m", limit=10)

        raw_abs, raw_pct = calculate_raw_spread(65000.0, 65420.0)
        exec_lb_sb = calculate_executable_spread_long_binance_short_bybit_pct(65005.0, 65415.0)
        exec_lby_sbn = calculate_executable_spread_long_bybit_short_binance_pct(65425.0, 64995.0)

        assert binance_provider.fetch_calls == 2
        assert bybit_provider.fetch_calls == 2
        assert overview_before == []
        assert len(overview_after) == 1
        assert overview_after[0]["canonical_symbol"] == "BTCUSDT"
        assert overview_after[0]["raw_spread_abs"] == raw_abs
        assert overview_after[0]["raw_spread_pct"] == raw_pct
        assert overview_after[0]["exec_long_binance_short_bybit_pct"] == exec_lb_sb
        assert overview_after[0]["exec_long_bybit_short_binance_pct"] == exec_lby_sbn
        assert overview_after[0]["display_spread_pct"] == exec_lb_sb
        assert overview_after[0]["display_abs_spread_pct"] == exec_lb_sb
        assert overview_after[0]["trade_action"] == "SELL_SPREAD"
        assert overview_after[0]["spread_direction"] == "LONG_BINANCE_SHORT_BYBIT"
        assert overview_after[0]["is_positive_direction"] is True
        assert overview_after[0]["duration_seconds"] == 61
        assert len(candles) == 2

        await monitor.stop()
        await db.close()

    asyncio.run(scenario())


def test_spread_monitor_overview_is_empty_before_start(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-idle.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        binance_provider = _FakeProvider(
            "binance",
            symbols=[],
            snapshots={},
        )
        bybit_provider = _FakeProvider(
            "bybit",
            symbols=[],
            snapshots={},
        )

        monitor = SpreadMonitor(
            repository=repo,
            matcher=SpreadSymbolMatcher(),
            tracker=SpreadEventTracker(),
            aggregator=SpreadAggregator(timeframes=("1m", "5m")),
            binance_provider=binance_provider,
            bybit_provider=bybit_provider,
            threshold_pct=0.6,
            poll_interval_seconds=0.0,
        )

        try:
            assert monitor.is_started is False
            assert await monitor.get_overview() == []
            assert await monitor.get_live_overview() == []
        finally:
            await monitor.stop()
            await db.close()

    asyncio.run(scenario())


def test_spread_monitor_exposes_live_overview_before_qualification(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-live.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        binance_provider = _FakeProvider(
            "binance",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "TRADING"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65000.0, "bid": 64995.0, "ask": 65005.0, "funding_rate": -0.0012},
            },
        )
        bybit_provider = _FakeProvider(
            "bybit",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "Trading"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65420.0, "bid": 65415.0, "ask": 65425.0, "funding_rate": -0.0008},
            },
        )

        monitor = SpreadMonitor(
            repository=repo,
            matcher=SpreadSymbolMatcher(),
            tracker=SpreadEventTracker(),
            aggregator=SpreadAggregator(timeframes=("1m", "5m")),
            binance_provider=binance_provider,
            bybit_provider=bybit_provider,
            threshold_pct=0.6,
            poll_interval_seconds=0.0,
        )

        await monitor.start()
        try:
            observed_at = datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc)
            await monitor.refresh_once(observed_at=observed_at)

            qualified = await monitor.get_overview()
            live = await monitor.get_live_overview(limit=20)
        finally:
            await monitor.stop()
            await db.close()

        assert qualified == []
        assert len(live) == 1
        assert live[0]["canonical_symbol"] == "BTCUSDT"
        assert live[0]["duration_seconds"] == 0
        assert live[0]["is_qualified"] is False
        assert live[0]["is_above_threshold"] is True
        assert live[0]["trade_action"] == "SELL_SPREAD"
        assert live[0]["display_spread_pct"] > 0

    asyncio.run(scenario())


def test_spread_monitor_exposes_negative_live_spread_for_reverse_direction(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-live-negative.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        binance_provider = _FakeProvider(
            "binance",
            symbols=[
                {"symbol": "ETHUSDT", "base_asset": "ETH", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "TRADING"},
            ],
            snapshots={
                "ETHUSDT": {"last": 3000.0, "bid": 2999.0, "ask": 3001.0, "funding_rate": -0.0004},
            },
        )
        bybit_provider = _FakeProvider(
            "bybit",
            symbols=[
                {"symbol": "ETHUSDT", "base_asset": "ETH", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "Trading"},
            ],
            snapshots={
                "ETHUSDT": {"last": 2950.0, "bid": 2949.0, "ask": 2951.0, "funding_rate": -0.0002},
            },
        )

        monitor = SpreadMonitor(
            repository=repo,
            matcher=SpreadSymbolMatcher(),
            tracker=SpreadEventTracker(),
            aggregator=SpreadAggregator(timeframes=("1m", "5m")),
            binance_provider=binance_provider,
            bybit_provider=bybit_provider,
            threshold_pct=0.6,
            poll_interval_seconds=0.0,
        )

        await monitor.start()
        try:
            observed_at = datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc)
            await monitor.refresh_once(observed_at=observed_at)
            live = await monitor.get_live_overview(limit=20)
        finally:
            await monitor.stop()
            await db.close()

        assert len(live) == 1
        assert live[0]["canonical_symbol"] == "ETHUSDT"
        assert live[0]["trade_action"] == "BUY_SPREAD"
        assert live[0]["spread_direction"] == "LONG_BYBIT_SHORT_BINANCE"
        assert live[0]["display_spread_pct"] < 0
        assert live[0]["display_abs_spread_pct"] == abs(live[0]["display_spread_pct"])
        assert live[0]["is_positive_direction"] is False
        assert live[0]["is_above_threshold"] is True

    asyncio.run(scenario())


def test_spread_monitor_poll_summary_logs_at_debug_not_info(tmp_path, monkeypatch):
    async def scenario():
        db = Database(tmp_path / "spread-log-level.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        binance_provider = _FakeProvider(
            "binance",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "TRADING"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65000.0, "bid": 64995.0, "ask": 65005.0, "funding_rate": -0.0012},
            },
        )
        bybit_provider = _FakeProvider(
            "bybit",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "Trading"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65420.0, "bid": 65415.0, "ask": 65425.0, "funding_rate": -0.0008},
            },
        )

        monitor = SpreadMonitor(
            repository=repo,
            matcher=SpreadSymbolMatcher(),
            tracker=SpreadEventTracker(),
            aggregator=SpreadAggregator(timeframes=("1m", "5m")),
            binance_provider=binance_provider,
            bybit_provider=bybit_provider,
            threshold_pct=0.6,
            poll_interval_seconds=0.0,
        )

        info_messages = []
        debug_messages = []

        def fake_info(message, *args, **kwargs):
            info_messages.append(message % args if args else message)

        def fake_debug(message, *args, **kwargs):
            debug_messages.append(message % args if args else message)

        monkeypatch.setattr("core.spread_monitor.logger.info", fake_info)
        monkeypatch.setattr("core.spread_monitor.logger.debug", fake_debug)

        await monitor.start()
        try:
            observed_at = datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc)
            await monitor.refresh_once(observed_at=observed_at)
        finally:
            await monitor.stop()
            await db.close()

        assert info_messages == []
        assert any("Spread poll: universe=1" in message for message in debug_messages)

    asyncio.run(scenario())


def test_spread_monitor_drops_stale_overview_when_one_provider_snapshot_disappears(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-missing.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        binance_provider = _FakeProvider(
            "binance",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "TRADING"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65000.0, "bid": 64995.0, "ask": 65005.0, "funding_rate": -0.0012},
            },
        )
        bybit_provider = _FakeProvider(
            "bybit",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "Trading"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65420.0, "bid": 65415.0, "ask": 65425.0, "funding_rate": -0.0008},
            },
        )

        monitor = SpreadMonitor(
            repository=repo,
            matcher=SpreadSymbolMatcher(),
            tracker=SpreadEventTracker(),
            aggregator=SpreadAggregator(timeframes=("1m", "5m")),
            binance_provider=binance_provider,
            bybit_provider=bybit_provider,
            threshold_pct=0.6,
            poll_interval_seconds=0.0,
        )

        await monitor.start()
        try:
            first_time = datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc)
            second_time = first_time + timedelta(seconds=61)
            third_time = second_time + timedelta(seconds=5)

            await monitor.refresh_once(observed_at=first_time)
            await monitor.refresh_once(observed_at=second_time)
            assert len(await monitor.get_overview()) == 1

            bybit_provider._snapshots.pop("BTCUSDT", None)
            await monitor.refresh_once(observed_at=third_time)

            assert await monitor.get_overview() == []
        finally:
            await monitor.stop()
            await db.close()

    asyncio.run(scenario())


def test_spread_monitor_re_evaluates_active_events_immediately_on_threshold_change(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-threshold.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        binance_provider = _FakeProvider(
            "binance",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "TRADING"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65000.0, "bid": 64995.0, "ask": 65005.0, "funding_rate": -0.0012},
            },
        )
        bybit_provider = _FakeProvider(
            "bybit",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "Trading"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65420.0, "bid": 65415.0, "ask": 65425.0, "funding_rate": -0.0008},
            },
        )

        monitor = SpreadMonitor(
            repository=repo,
            matcher=SpreadSymbolMatcher(),
            tracker=SpreadEventTracker(),
            aggregator=SpreadAggregator(timeframes=("1m", "5m")),
            binance_provider=binance_provider,
            bybit_provider=bybit_provider,
            threshold_pct=0.6,
            poll_interval_seconds=0.0,
        )

        await monitor.start()
        try:
            first_time = datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc)
            second_time = first_time + timedelta(seconds=61)

            await monitor.refresh_once(observed_at=first_time)
            await monitor.refresh_once(observed_at=second_time)
            assert len(await monitor.get_overview()) == 1

            await monitor.set_threshold(0.8)

            assert await monitor.get_overview() == []
        finally:
            await monitor.stop()
            await db.close()

    asyncio.run(scenario())


def test_spread_monitor_starts_background_polling_loop(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-loop.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        binance_provider = _FakeProvider(
            "binance",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "TRADING"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65000.0, "bid": 64995.0, "ask": 65005.0, "funding_rate": -0.0012},
            },
        )
        bybit_provider = _FakeProvider(
            "bybit",
            symbols=[
                {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "Trading"},
            ],
            snapshots={
                "BTCUSDT": {"last": 65420.0, "bid": 65415.0, "ask": 65425.0, "funding_rate": -0.0008},
            },
        )

        monitor = SpreadMonitor(
            repository=repo,
            matcher=SpreadSymbolMatcher(),
            tracker=SpreadEventTracker(),
            aggregator=SpreadAggregator(timeframes=("1m",)),
            binance_provider=binance_provider,
            bybit_provider=bybit_provider,
            threshold_pct=0.6,
            poll_interval_seconds=0.01,
        )

        await monitor.start()
        try:
            await asyncio.wait_for(binance_provider.fetch_event.wait(), timeout=0.2)
            await asyncio.sleep(0.03)
            assert monitor._poll_task is not None
            assert not monitor._poll_task.done()
            assert binance_provider.fetch_calls >= 1
            assert bybit_provider.fetch_calls >= 1
        finally:
            await monitor.stop()
            await db.close()

        assert monitor._poll_task is None
        assert monitor.is_started is False

    asyncio.run(scenario())
