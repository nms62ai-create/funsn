"""Historical candle provider for Bybit spread charting."""

from storage.spread_models import SpreadExchangeCandle

from core.exchanges.spread_history_provider_base import SpreadHistoryProviderBase


class BybitSpreadHistoryProvider(SpreadHistoryProviderBase):
    INTERVAL_MAP = {
        "1m": "1",
        "5m": "5",
        "15m": "15",
        "1h": "60",
    }

    def __init__(self, adapter):
        super().__init__("bybit", adapter)

    async def fetch_candles(
        self,
        symbol: str,
        resolution: str,
        start_ts,
        end_ts,
    ) -> list[SpreadExchangeCandle]:
        get_kline_history = getattr(self.adapter, "get_kline_history", None)
        if not callable(get_kline_history):
            return []
        interval = self.INTERVAL_MAP.get(resolution, resolution)

        rows = await get_kline_history(
            str(symbol).upper(),
            interval,
            int(start_ts.timestamp() * 1000),
            end_time_ms=int(end_ts.timestamp() * 1000),
        )
        candles = []
        for row in rows:
            candles.append(
                SpreadExchangeCandle(
                    exchange="bybit",
                    symbol=str(symbol).upper(),
                    resolution=resolution,
                    bucket_start_ts=start_ts.__class__.fromtimestamp(
                        int(row.get("startTime", 0)) / 1000,
                        tz=start_ts.tzinfo,
                    ),
                    open=float(row.get("openPrice", 0) or 0),
                    high=float(row.get("highPrice", 0) or 0),
                    low=float(row.get("lowPrice", 0) or 0),
                    close=float(row.get("closePrice", 0) or 0),
                    volume=float(row.get("volume", 0) or 0),
                )
            )
        candles.sort(key=lambda candle: candle.bucket_start_ts)
        return candles
