import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path

from core.spread_symbol_registry import SpreadSymbolRecord
from storage.spread_models import SpreadExchangeCandle


ROOT = Path(__file__).resolve().parent.parent


def test_spread_chart_service_module_exists():
    service_path = ROOT / "backend" / "core" / "spread_chart_service.py"

    assert service_path.exists()


def test_spread_chart_service_declares_chart_contract():
    service_path = ROOT / "backend" / "core" / "spread_chart_service.py"
    source = service_path.read_text(encoding="utf-8")

    assert "class SpreadChartService" in source
    assert "get_chart" in source
    assert "series" in source
    assert "std_bands" in source
    assert "live_state" in source


class _FakeHistoryProvider:
    def __init__(self, exchange_name: str, candles: list[SpreadExchangeCandle] | None = None):
        self.exchange_name = exchange_name
        self.candles = list(candles or [])
        self.calls = []

    async def fetch_candles(self, symbol: str, resolution: str, start_ts, end_ts):
        self.calls.append((symbol, resolution, start_ts, end_ts))
        return list(self.candles)


class _FakeSpreadRepository:
    def __init__(self, symbol_map: list[SpreadSymbolRecord], cached_candles: list[SpreadExchangeCandle] | None = None):
        self.symbol_map = list(symbol_map)
        self.cached_candles = list(cached_candles or [])
        self.upserted = []

    async def get_active_symbol_map(self):
        return list(self.symbol_map)

    async def get_exchange_candles(self, exchange: str, symbol: str, resolution: str, start_ts, end_ts):
        return [
            candle
            for candle in self.cached_candles
            if candle.exchange == exchange
            and candle.symbol == symbol
            and candle.resolution == resolution
            and start_ts <= candle.bucket_start_ts <= end_ts
        ]

    async def get_exchange_candle_coverage(self, exchange: str, symbol: str, resolution: str, start_ts, end_ts):
        rows = await self.get_exchange_candles(exchange, symbol, resolution, start_ts, end_ts)
        if not rows:
            return {"count": 0, "first_bucket_start_ts": None, "last_bucket_start_ts": None}
        return {
            "count": len(rows),
            "first_bucket_start_ts": rows[0].bucket_start_ts,
            "last_bucket_start_ts": rows[-1].bucket_start_ts,
        }

    async def upsert_exchange_candles(self, candles: list[SpreadExchangeCandle]):
        self.upserted.extend(candles)
        existing_keys = {
            (c.exchange, c.symbol, c.resolution, c.bucket_start_ts): index
            for index, c in enumerate(self.cached_candles)
        }
        for candle in candles:
            key = (candle.exchange, candle.symbol, candle.resolution, candle.bucket_start_ts)
            if key in existing_keys:
                self.cached_candles[existing_keys[key]] = candle
            else:
                self.cached_candles.append(candle)


def _build_exchange_candle(exchange: str, symbol: str, resolution: str, bucket_start_ts: datetime, close: float) -> SpreadExchangeCandle:
    return SpreadExchangeCandle(
        exchange=exchange,
        symbol=symbol,
        resolution=resolution,
        bucket_start_ts=bucket_start_ts,
        open=close - 10.0,
        high=close + 5.0,
        low=close - 15.0,
        close=close,
        volume=100.0,
    )


def test_spread_chart_service_builds_payload_from_cached_exchange_candles():
    async def scenario():
        from core.spread_chart_service import SpreadChartService

        start_ts = datetime(2026, 4, 14, 12, 0, tzinfo=timezone.utc)
        symbol_map = [
            SpreadSymbolRecord(
                canonical_symbol="BTCUSDT",
                base_asset="BTC",
                quote_asset="USDT",
                contract_type="PERPETUAL",
                binance_symbol="BTCUSDT",
                bybit_symbol="BTCUSDT",
            )
        ]
        cached = [
            _build_exchange_candle("binance", "BTCUSDT", "5m", start_ts, 65000.0),
            _build_exchange_candle("binance", "BTCUSDT", "5m", start_ts + timedelta(minutes=5), 65100.0),
            _build_exchange_candle("bybit", "BTCUSDT", "5m", start_ts, 65150.0),
            _build_exchange_candle("bybit", "BTCUSDT", "5m", start_ts + timedelta(minutes=5), 65200.0),
        ]
        repo = _FakeSpreadRepository(symbol_map=symbol_map, cached_candles=cached)
        binance_provider = _FakeHistoryProvider("binance")
        bybit_provider = _FakeHistoryProvider("bybit")
        service = SpreadChartService(
            repository=repo,
            binance_history_provider=binance_provider,
            bybit_history_provider=bybit_provider,
            now_provider=lambda: start_ts + timedelta(minutes=10),
        )

        payload = await service.get_chart(
            "BTCUSDT",
            resolution="5m",
            range_key="1h",
            from_ts=start_ts.isoformat(),
            to_ts=(start_ts + timedelta(minutes=5)).isoformat(),
        )

        assert payload["canonical_symbol"] == "BTCUSDT"
        assert payload["resolution"] == "5m"
        assert payload["range"] == "1h"
        assert payload["window"]["source"] == "cache"
        assert len(payload["series"]["prices"]["binance"]) == 2
        assert len(payload["series"]["prices"]["bybit"]) == 2
        assert len(payload["series"]["spread"]["raw"]) == 2
        assert len(payload["series"]["spread"]["exec_lb_sb"]) == 2
        assert len(payload["series"]["spread"]["z_score"]) == 2
        assert "pos_1" in payload["series"]["spread"]["std_bands"]
        assert payload["stats"]["sample_count"] == 2
        assert payload["stats"]["latest_raw_spread_pct"] is not None
        assert payload["stats"]["latest_exec_lb_sb_pct"] is not None
        assert payload["stats"]["latest_exec_lby_sbn_pct"] is not None
        assert payload["stats"]["latest_z_score"] is not None
        assert payload["stats"]["period_min_raw_spread_pct"] <= payload["stats"]["period_max_raw_spread_pct"]
        assert binance_provider.calls == []
        assert bybit_provider.calls == []

    asyncio.run(scenario())


def test_spread_chart_service_backfills_missing_candles_before_assembling_payload():
    async def scenario():
        from core.spread_chart_service import SpreadChartService

        start_ts = datetime(2026, 4, 14, 8, 0, tzinfo=timezone.utc)
        symbol_map = [
            SpreadSymbolRecord(
                canonical_symbol="ETHUSDT",
                base_asset="ETH",
                quote_asset="USDT",
                contract_type="PERPETUAL",
                binance_symbol="ETHUSDT",
                bybit_symbol="ETHUSDT",
            )
        ]
        repo = _FakeSpreadRepository(symbol_map=symbol_map, cached_candles=[])
        binance_provider = _FakeHistoryProvider(
            "binance",
            candles=[
                _build_exchange_candle("binance", "ETHUSDT", "1h", start_ts, 3000.0),
                _build_exchange_candle("binance", "ETHUSDT", "1h", start_ts + timedelta(hours=1), 3010.0),
            ],
        )
        bybit_provider = _FakeHistoryProvider(
            "bybit",
            candles=[
                _build_exchange_candle("bybit", "ETHUSDT", "1h", start_ts, 3008.0),
                _build_exchange_candle("bybit", "ETHUSDT", "1h", start_ts + timedelta(hours=1), 3015.0),
            ],
        )
        service = SpreadChartService(
            repository=repo,
            binance_history_provider=binance_provider,
            bybit_history_provider=bybit_provider,
            now_provider=lambda: start_ts + timedelta(hours=2),
        )

        payload = await service.get_chart("ETHUSDT", resolution="1h", range_key="4h")

        assert payload["window"]["source"] == "mixed"
        assert len(repo.upserted) == 4
        assert len(binance_provider.calls) == 1
        assert len(bybit_provider.calls) == 1
        assert len(payload["series"]["prices"]["binance"]) == 2
        assert len(payload["series"]["spread"]["raw"]) == 2
        assert payload["warnings"] == []

    asyncio.run(scenario())


def test_spread_chart_service_refetches_when_cached_window_is_only_partial():
    async def scenario():
        from core.spread_chart_service import SpreadChartService

        start_ts = datetime(2026, 4, 14, 8, 0, tzinfo=timezone.utc)
        symbol_map = [
            SpreadSymbolRecord(
                canonical_symbol="SOLUSDT",
                base_asset="SOL",
                quote_asset="USDT",
                contract_type="PERPETUAL",
                binance_symbol="SOLUSDT",
                bybit_symbol="SOLUSDT",
            )
        ]
        cached = [
            _build_exchange_candle("binance", "SOLUSDT", "1h", start_ts + timedelta(hours=1), 140.0),
            _build_exchange_candle("bybit", "SOLUSDT", "1h", start_ts + timedelta(hours=1), 141.0),
        ]
        repo = _FakeSpreadRepository(symbol_map=symbol_map, cached_candles=cached)
        binance_provider = _FakeHistoryProvider(
            "binance",
            candles=[
                _build_exchange_candle("binance", "SOLUSDT", "1h", start_ts, 138.0),
                _build_exchange_candle("binance", "SOLUSDT", "1h", start_ts + timedelta(hours=1), 140.0),
            ],
        )
        bybit_provider = _FakeHistoryProvider(
            "bybit",
            candles=[
                _build_exchange_candle("bybit", "SOLUSDT", "1h", start_ts, 139.0),
                _build_exchange_candle("bybit", "SOLUSDT", "1h", start_ts + timedelta(hours=1), 141.0),
            ],
        )
        service = SpreadChartService(
            repository=repo,
            binance_history_provider=binance_provider,
            bybit_history_provider=bybit_provider,
            now_provider=lambda: start_ts + timedelta(hours=2),
        )

        payload = await service.get_chart("SOLUSDT", resolution="1h", range_key="4h")

        assert len(binance_provider.calls) == 1
        assert len(bybit_provider.calls) == 1
        assert len(payload["series"]["prices"]["binance"]) >= 2
        assert payload["window"]["source"] == "mixed"

    asyncio.run(scenario())


def test_spread_chart_service_inserts_nulls_for_missing_buckets_in_aligned_window():
    async def scenario():
        from core.spread_chart_service import SpreadChartService

        start_ts = datetime(2026, 4, 14, 12, 0, tzinfo=timezone.utc)
        symbol_map = [
            SpreadSymbolRecord(
                canonical_symbol="ARIAUSDT",
                base_asset="ARIA",
                quote_asset="USDT",
                contract_type="PERPETUAL",
                binance_symbol="ARIAUSDT",
                bybit_symbol="ARIAUSDT",
            )
        ]
        cached = [
            _build_exchange_candle("binance", "ARIAUSDT", "1m", start_ts, 1.00),
            _build_exchange_candle("binance", "ARIAUSDT", "1m", start_ts + timedelta(minutes=1), 1.10),
            _build_exchange_candle("binance", "ARIAUSDT", "1m", start_ts + timedelta(minutes=3), 1.30),
            _build_exchange_candle("bybit", "ARIAUSDT", "1m", start_ts, 1.02),
            _build_exchange_candle("bybit", "ARIAUSDT", "1m", start_ts + timedelta(minutes=1), 1.12),
            _build_exchange_candle("bybit", "ARIAUSDT", "1m", start_ts + timedelta(minutes=3), 1.35),
        ]
        repo = _FakeSpreadRepository(symbol_map=symbol_map, cached_candles=cached)
        service = SpreadChartService(
            repository=repo,
            binance_history_provider=_FakeHistoryProvider("binance"),
            bybit_history_provider=_FakeHistoryProvider("bybit"),
            now_provider=lambda: start_ts + timedelta(minutes=4),
        )

        payload = await service.get_chart("ARIAUSDT", resolution="1m", range_key="1h")

        raw_series = payload["series"]["spread"]["raw"]
        assert len(raw_series) >= 4
        missing_bucket = next(point for point in raw_series if point[0] == (start_ts + timedelta(minutes=2)).isoformat())
        assert missing_bucket[1] is None
        assert payload["stats"]["sample_count"] == 3
        assert any("gap" in warning.lower() for warning in payload["warnings"])

    asyncio.run(scenario())
