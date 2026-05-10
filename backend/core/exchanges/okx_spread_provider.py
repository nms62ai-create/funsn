"""Future spread market provider stub for OKX."""

from core.exchanges.spread_market_provider_base import SpreadMarketProviderBase


class OkxSpreadProvider(SpreadMarketProviderBase):
    async def load_symbols(self) -> list[dict]:
        return []

    async def fetch_all_snapshots(self) -> dict[str, dict]:
        return {}
