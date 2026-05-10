"""Spread market provider for Bybit."""

from core.exchanges.spread_market_provider_base import SpreadMarketProviderBase


class BybitSpreadProvider(SpreadMarketProviderBase):
    def __init__(self, adapter):
        super().__init__("bybit", adapter)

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

    async def fetch_all_snapshots(self) -> dict[str, dict]:
        snapshots: dict[str, dict] = {}
        get_market_tickers = getattr(self.adapter, "get_market_tickers", None)
        if not callable(get_market_tickers):
            return snapshots

        for ticker in await get_market_tickers():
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
                "funding_rate": (
                    float(ticker.get("funding_rate"))
                    if ticker.get("funding_rate") is not None
                    else None
                ),
            }

        return snapshots
