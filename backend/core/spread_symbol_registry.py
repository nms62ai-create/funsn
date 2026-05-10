"""Canonical symbol registry for spread scanner."""

from dataclasses import dataclass


@dataclass
class SpreadSymbolRecord:
    canonical_symbol: str
    base_asset: str
    quote_asset: str
    contract_type: str
    binance_symbol: str | None = None
    bybit_symbol: str | None = None
    okx_symbol: str | None = None
    mexc_symbol: str | None = None
    bitget_symbol: str | None = None
    bingx_symbol: str | None = None
    is_active: bool = True


class SpreadSymbolRegistry:
    def __init__(self, records: list[SpreadSymbolRecord] | None = None):
        self._records = list(records or [])

    def get_active_symbols(self) -> list[SpreadSymbolRecord]:
        return [record for record in self._records if record.is_active]

    def all(self) -> list[SpreadSymbolRecord]:
        return list(self._records)
