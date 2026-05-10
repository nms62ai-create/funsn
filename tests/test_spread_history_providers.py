import asyncio
import importlib.util
from datetime import datetime, timedelta, timezone


def test_binance_history_provider_returns_normalized_exchange_candles():
    async def scenario():
        module_spec = importlib.util.find_spec("core.exchanges.binance_spread_history_provider")
        assert module_spec is not None
        module = importlib.util.module_from_spec(module_spec)
        module_spec.loader.exec_module(module)
        provider_cls = getattr(module, "BinanceSpreadHistoryProvider", None)
        assert provider_cls is not None

        class _FakeAdapter:
            async def get_klines(self, symbol, interval, start_time_ms, end_time_ms=None, limit=1000):
                return [
                    {
                        "open_time": int(start_time_ms),
                        "open": "65000",
                        "high": "65100",
                        "low": "64950",
                        "close": "65080",
                        "volume": "1234.5",
                    }
                ]

        provider = provider_cls(_FakeAdapter())
        start_ts = datetime(2026, 4, 14, 12, 0, tzinfo=timezone.utc)
        candles = await provider.fetch_candles(
            "BTCUSDT",
            "5m",
            start_ts,
            start_ts + timedelta(minutes=5),
        )

        assert len(candles) == 1
        assert candles[0].exchange == "binance"
        assert candles[0].symbol == "BTCUSDT"
        assert candles[0].resolution == "5m"
        assert candles[0].bucket_start_ts == start_ts
        assert candles[0].close == 65080.0

    asyncio.run(scenario())


def test_bybit_history_provider_returns_normalized_exchange_candles():
    async def scenario():
        module_spec = importlib.util.find_spec("core.exchanges.bybit_spread_history_provider")
        assert module_spec is not None
        module = importlib.util.module_from_spec(module_spec)
        module_spec.loader.exec_module(module)
        provider_cls = getattr(module, "BybitSpreadHistoryProvider", None)
        assert provider_cls is not None

        class _FakeAdapter:
            async def get_kline_history(self, symbol, interval, start_time_ms, end_time_ms=None, limit=1000):
                return [
                    {
                        "startTime": str(start_time_ms),
                        "openPrice": "3000",
                        "highPrice": "3010",
                        "lowPrice": "2995",
                        "closePrice": "3005",
                        "volume": "55.2",
                    }
                ]

        provider = provider_cls(_FakeAdapter())
        start_ts = datetime(2026, 4, 14, 8, 0, tzinfo=timezone.utc)
        candles = await provider.fetch_candles(
            "ETHUSDT",
            "1h",
            start_ts,
            start_ts + timedelta(hours=1),
        )

        assert len(candles) == 1
        assert candles[0].exchange == "bybit"
        assert candles[0].symbol == "ETHUSDT"
        assert candles[0].resolution == "1h"
        assert candles[0].bucket_start_ts == start_ts
        assert candles[0].close == 3005.0

    asyncio.run(scenario())


def test_bybit_history_provider_maps_resolution_to_exchange_interval():
    async def scenario():
        module_spec = importlib.util.find_spec("core.exchanges.bybit_spread_history_provider")
        assert module_spec is not None
        module = importlib.util.module_from_spec(module_spec)
        module_spec.loader.exec_module(module)
        provider_cls = getattr(module, "BybitSpreadHistoryProvider", None)
        assert provider_cls is not None

        captured = {}

        class _FakeAdapter:
            async def get_kline_history(self, symbol, interval, start_time_ms, end_time_ms=None, limit=1000):
                captured["interval"] = interval
                return [
                    {
                        "startTime": str(start_time_ms),
                        "openPrice": "3000",
                        "highPrice": "3010",
                        "lowPrice": "2995",
                        "closePrice": "3005",
                        "volume": "55.2",
                    }
                ]

        provider = provider_cls(_FakeAdapter())
        start_ts = datetime(2026, 4, 14, 8, 0, tzinfo=timezone.utc)
        await provider.fetch_candles(
            "ETHUSDT",
            "5m",
            start_ts,
            start_ts + timedelta(minutes=5),
        )

        assert captured["interval"] == "5"

    asyncio.run(scenario())
