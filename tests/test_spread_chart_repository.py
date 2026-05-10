import asyncio
from datetime import datetime, timedelta, timezone

import storage.spread_models as spread_models
from storage.crypto import KeyVault
from storage.database import Database
from storage.spread_repository import SpreadRepository


def test_spread_repository_upserts_and_reads_exchange_chart_candles(tmp_path):
    async def scenario():
        candle_model = getattr(spread_models, "SpreadExchangeCandle", None)
        assert candle_model is not None

        db = Database(tmp_path / "spread-chart.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        assert hasattr(repo, "upsert_exchange_candles")
        assert hasattr(repo, "get_exchange_candles")

        start_ts = datetime(2026, 4, 14, 12, 0, tzinfo=timezone.utc)
        candle = candle_model(
            exchange="binance",
            symbol="BTCUSDT",
            resolution="5m",
            bucket_start_ts=start_ts,
            open=65000.0,
            high=65150.0,
            low=64980.0,
            close=65100.0,
            volume=1234.5,
        )

        await repo.upsert_exchange_candles([candle])
        candles = await repo.get_exchange_candles(
            exchange="binance",
            symbol="BTCUSDT",
            resolution="5m",
            start_ts=start_ts,
            end_ts=start_ts + timedelta(minutes=5),
        )
        await db.close()

        assert len(candles) == 1
        assert candles[0].exchange == "binance"
        assert candles[0].symbol == "BTCUSDT"
        assert candles[0].close == 65100.0

    asyncio.run(scenario())


def test_spread_repository_reports_exchange_candle_coverage(tmp_path):
    async def scenario():
        candle_model = getattr(spread_models, "SpreadExchangeCandle", None)
        assert candle_model is not None

        db = Database(tmp_path / "spread-chart-coverage.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        assert hasattr(repo, "get_exchange_candle_coverage")

        start_ts = datetime(2026, 4, 14, 0, 0, tzinfo=timezone.utc)
        candles = [
            candle_model(
                exchange="bybit",
                symbol="ETHUSDT",
                resolution="1h",
                bucket_start_ts=start_ts + timedelta(hours=index),
                open=3000.0 + index,
                high=3010.0 + index,
                low=2990.0 + index,
                close=3005.0 + index,
                volume=10.0 + index,
            )
            for index in range(3)
        ]
        await repo.upsert_exchange_candles(candles)

        coverage = await repo.get_exchange_candle_coverage(
            exchange="bybit",
            symbol="ETHUSDT",
            resolution="1h",
            start_ts=start_ts,
            end_ts=start_ts + timedelta(hours=4),
        )
        await db.close()

        assert coverage["count"] == 3
        assert coverage["first_bucket_start_ts"] == start_ts
        assert coverage["last_bucket_start_ts"] == start_ts + timedelta(hours=2)

    asyncio.run(scenario())
