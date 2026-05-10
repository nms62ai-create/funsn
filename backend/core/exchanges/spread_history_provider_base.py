"""Base contract for spread chart historical candle providers."""

from storage.spread_models import SpreadExchangeCandle


class SpreadHistoryProviderBase:
    def __init__(self, exchange_name: str, adapter):
        self.exchange_name = exchange_name
        self.adapter = adapter

    async def fetch_candles(
        self,
        symbol: str,
        resolution: str,
        start_ts,
        end_ts,
    ) -> list[SpreadExchangeCandle]:
        raise NotImplementedError
