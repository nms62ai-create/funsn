"""Base contract for spread market providers."""

from abc import ABC, abstractmethod


class SpreadMarketProviderBase(ABC):
    def __init__(self, exchange_name: str, adapter):
        self.exchange_name = exchange_name
        self.adapter = adapter

    @staticmethod
    def _symbol_row(symbol: str) -> dict:
        normalized = str(symbol or "").upper()
        if not normalized.endswith("USDT"):
            return {}
        return {
            "symbol": normalized,
            "base_asset": normalized[:-4],
            "quote_asset": "USDT",
            "contract_type": "PERPETUAL",
            "status": "TRADING",
        }

    @abstractmethod
    async def load_symbols(self) -> list[dict]:
        ...

    @abstractmethod
    async def fetch_all_snapshots(self) -> dict[str, dict]:
        ...
