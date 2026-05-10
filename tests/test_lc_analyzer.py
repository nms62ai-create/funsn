import asyncio
from datetime import datetime, timezone

import pytest

from core.lc_analyzer import FundingEventAnalyzer
from storage.crypto import KeyVault
from storage.database import Database
from storage.models import FundingEventObservation


def test_funding_event_observation_to_dict_exposes_walkthrough_metrics():
    observation = FundingEventObservation(
        exchange="binance",
        symbol="BTCUSDT",
        t0_time=datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc),
        funding_rate=-0.02,
        reference_price=100.0,
        low_5s=98.0,
        low_5s_ms=1800,
        drop_5s_pct=0.02,
        drop_5s_multiple=1.0,
        rebound_5s_high=99.4,
        rebound_5s_ms=4200,
        rebound_5s_pct=0.014285714,
        rebound_5s_ratio=0.7142857,
    )

    data = observation.to_dict()

    assert data["exchange"] == "binance"
    assert data["low_5s_ms"] == 1800
    assert data["drop_5s_pct"] == 0.02
    assert data["drop_5s_multiple"] == 1.0
    assert data["rebound_5s_high"] == 99.4
    assert data["rebound_5s_ms"] == 4200
    assert data["rebound_5s_pct"] == 0.014285714
    assert data["rebound_5s_ratio"] == 0.7142857


def test_database_roundtrip_preserves_extended_funding_observation_metrics(tmp_path):
    async def scenario():
        vault = KeyVault(tmp_path / "test.key")
        db = Database(tmp_path / "test.db", vault)
        await db.connect()

        t0_time = datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc)
        observation = FundingEventObservation(
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=t0_time,
            funding_rate=-0.02,
            reference_price=100.0,
            low_5s=98.0,
            low_15s=97.8,
            low_30s=97.5,
            low_60s=97.2,
            low_5s_ms=1800,
            low_15s_ms=6400,
            low_30s_ms=12100,
            low_60s_ms=21200,
            drop_5s_pct=0.02,
            drop_5s_multiple=1.0,
            rebound_5s_high=99.4,
            rebound_5s_ms=4200,
            rebound_5s_pct=0.014,
            rebound_5s_ratio=0.7,
            created_at=datetime(2026, 4, 12, 8, 2, tzinfo=timezone.utc),
        )

        observation_id = await db.save_observation(observation)
        rows = await db.get_observations_for_symbol("BTCUSDT", limit=5)
        await db.close()

        assert observation_id >= 1
        assert len(rows) == 1
        loaded = rows[0]
        assert loaded.exchange == "binance"
        assert loaded.t0_time == t0_time
        assert loaded.low_5s_ms == 1800
        assert loaded.low_15s_ms == 6400
        assert loaded.low_30s_ms == 12100
        assert loaded.low_60s_ms == 21200
        assert loaded.drop_5s_pct == 0.02
        assert loaded.drop_5s_multiple == 1.0
        assert loaded.rebound_5s_high == 99.4
        assert loaded.rebound_5s_ms == 4200
        assert loaded.rebound_5s_pct == 0.014
        assert loaded.rebound_5s_ratio == 0.7

    asyncio.run(scenario())


class _FakeAnalyzerDb:
    def __init__(self, symbol_rows=None, recent_rows=None):
        self.symbol_rows = list(symbol_rows or [])
        self.recent_rows = list(recent_rows or [])
        self.saved = []

    async def get_observations_for_symbol(self, symbol: str, limit: int = 50):
        return [row for row in self.symbol_rows if row.symbol == symbol][:limit]

    async def get_recent_observations(self, start_time, end_time, limit: int = 200):
        return list(self.recent_rows)[:limit]

    async def save_observation(self, obs):
        self.saved.append(obs)
        return len(self.saved)


def _obs(
    symbol: str,
    *,
    funding_rate: float,
    reference_price: float,
    low_5s: float,
    rebound_5s_high: float,
    t0_day: int,
):
    drop_pct = (reference_price - low_5s) / reference_price
    rebound_pct = (rebound_5s_high - low_5s) / low_5s
    return FundingEventObservation(
        exchange="binance",
        symbol=symbol,
        t0_time=datetime(2026, 4, t0_day, 8, 0, tzinfo=timezone.utc),
        funding_rate=funding_rate,
        reference_price=reference_price,
        low_5s=low_5s,
        drop_5s_pct=drop_pct,
        drop_5s_multiple=drop_pct / abs(funding_rate),
        rebound_5s_high=rebound_5s_high,
        rebound_5s_pct=rebound_pct,
        rebound_5s_ratio=(rebound_pct / drop_pct) if drop_pct else None,
    )


def test_analyzer_prefers_same_symbol_events_for_high_confidence():
    async def scenario():
        db = _FakeAnalyzerDb(symbol_rows=[
            _obs("BTCUSDT", funding_rate=-0.02, reference_price=100.0, low_5s=98.4, rebound_5s_high=99.2, t0_day=9),
            _obs("BTCUSDT", funding_rate=-0.02, reference_price=100.0, low_5s=98.0, rebound_5s_high=99.0, t0_day=10),
            _obs("BTCUSDT", funding_rate=-0.02, reference_price=100.0, low_5s=97.6, rebound_5s_high=98.8, t0_day=11),
        ], recent_rows=[])
        analyzer = FundingEventAnalyzer(db)
        analyzer._fetch_and_create_observation = lambda *_args, **_kwargs: None

        result = await analyzer.analyze_past_events(
            "BTCUSDT",
            -0.02,
            datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc),
        )
        await analyzer.close()

        assert result["event_count"] == 3
        assert result["selected_event_count"] == 3
        assert result["same_symbol_event_count"] == 3
        assert result["total_valid_event_count"] == 3
        assert result["confidence"] == "high"
        assert result["history_source"] == "symbol"
        assert result["median_drop_multiple"] == pytest.approx(1.0)
        assert result["p70_drop_multiple"] == pytest.approx(1.2)
        assert result["median_rebound_ratio"] == pytest.approx(0.5)
        assert result["p70_rebound_ratio"] == pytest.approx(0.5)

    asyncio.run(scenario())


def test_analyzer_falls_back_to_recent_all_symbol_history_when_symbol_history_is_thin():
    async def scenario():
        db = _FakeAnalyzerDb(
            symbol_rows=[
                _obs("BTCUSDT", funding_rate=-0.02, reference_price=100.0, low_5s=98.0, rebound_5s_high=99.0, t0_day=11),
            ],
            recent_rows=[
                _obs("BTCUSDT", funding_rate=-0.02, reference_price=100.0, low_5s=98.0, rebound_5s_high=99.0, t0_day=11),
                _obs("ETHUSDT", funding_rate=-0.01, reference_price=200.0, low_5s=197.6, rebound_5s_high=198.8, t0_day=10),
                _obs("SOLUSDT", funding_rate=-0.01, reference_price=150.0, low_5s=148.8, rebound_5s_high=149.4, t0_day=9),
            ],
        )
        analyzer = FundingEventAnalyzer(db)
        analyzer._fetch_and_create_observation = lambda *_args, **_kwargs: None

        result = await analyzer.analyze_past_events(
            "BTCUSDT",
            -0.02,
            datetime(2026, 4, 12, 8, 0, tzinfo=timezone.utc),
        )
        await analyzer.close()

        assert result["event_count"] == 3
        assert result["selected_event_count"] == 3
        assert result["same_symbol_event_count"] == 1
        assert result["total_valid_event_count"] == 3
        assert result["confidence"] == "medium"
        assert result["history_source"] == "all"
        assert result["median_drop_multiple"] == pytest.approx(1.0)
        assert result["p70_drop_multiple"] == pytest.approx(1.2)
        assert result["median_rebound_ratio"] == pytest.approx(0.5)

    asyncio.run(scenario())
