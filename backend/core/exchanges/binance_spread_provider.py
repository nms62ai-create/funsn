"""Spread market provider for Binance."""

from core.exchanges.spread_market_provider_base import SpreadMarketProviderBase


class BinanceSpreadProvider(SpreadMarketProviderBase):
    def __init__(self, adapter):
        super().__init__("binance", adapter)
        self._funding: dict[str, float] = {}

    async def load_symbols(self) -> list[dict]:
        rows = []
        get_market_tickers = getattr(self.adapter, "get_market_tickers", None)
        if not callable(get_market_tickers):
            return rows
        for ticker in await get_market_tickers():
            row = self._symbol_row(ticker.get("symbol", ""))
            if row:
                rows.append(row)
        return rows

    async def _refresh_funding_rates(self) -> None:
        get_funding_rates = getattr(self.adapter, "get_funding_rates", None)
        if not callable(get_funding_rates):
            self._funding = {}
            return

        next_funding: dict[str, float] = {}
        for rate in await get_funding_rates():
            row = self._symbol_row(getattr(rate, "symbol", ""))
            if not row:
                continue
            next_funding[row["symbol"]] = float(rate.rate)
        self._funding = next_funding

    async def fetch_all_snapshots(self) -> dict[str, dict]:
        snapshots: dict[str, dict] = {}
        get_market_tickers = getattr(self.adapter, "get_market_tickers", None)
        if not callable(get_market_tickers):
            return snapshots

        market_rows = await get_market_tickers()
        await self._refresh_funding_rates()

        for ticker in market_rows:
            symbol = str(ticker.get("symbol", "")).upper()
            row = self._symbol_row(symbol)
            if not row:
                continue
            try:
                last = float(ticker.get("last", 0.0) or 0.0)
                bid = float(ticker.get("bid", 0.0) or 0.0)
                ask = float(ticker.get("ask", 0.0) or 0.0)
            except Exception:
                continue
            if last <= 0 or bid <= 0 or ask <= 0:
                continue
            snapshots[symbol] = {
                "last": last,
                "bid": bid,
                "ask": ask,
                "timestamp": int(ticker.get("timestamp", 0) or 0),
                "funding_rate": self._funding.get(symbol),
            }

        return snapshots
