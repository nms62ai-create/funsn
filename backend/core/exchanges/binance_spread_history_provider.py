"""Historical candle provider for Binance spread charting."""

from storage.spread_models import SpreadExchangeCandle

from core.exchanges.spread_history_provider_base import SpreadHistoryProviderBase


class BinanceSpreadHistoryProvider(SpreadHistoryProviderBase):
    def __init__(self, adapter):
        super().__init__("binance", adapter)

    async def fetch_candles(
        self,
        symbol: str,
        resolution: str,
        start_ts,
        end_ts,
    ) -> list[SpreadExchangeCandle]:
        get_klines = getattr(self.adapter, "get_klines", None)
        if not callable(get_klines):
            return []

        rows = await get_klines(
            str(symbol).upper(),
            resolution,
            int(start_ts.timestamp() * 1000),
            end_time_ms=int(end_ts.timestamp() * 1000),
        )
        candles = []
        for row in rows:
            candles.append(
                SpreadExchangeCandle(
                    exchange="binance",
                    symbol=str(symbol).upper(),
                    resolution=resolution,
                    bucket_start_ts=start_ts.__class__.fromtimestamp(
                        int(row.get("open_time", 0)) / 1000,
                        tz=start_ts.tzinfo,
                    ),
                    open=float(row.get("open", 0) or 0),
                    high=float(row.get("high", 0) or 0),
                    low=float(row.get("low", 0) or 0),
                    close=float(row.get("close", 0) or 0),
                    volume=float(row.get("volume", 0) or 0),
                )
            )
        return candles
