"""Deterministic symbol matching for spread scanner."""

from core.spread_symbol_registry import SpreadSymbolRecord


class SpreadSymbolMatcher:
    @staticmethod
    def _is_supported(row: dict) -> bool:
        status = str(row.get("status", "")).strip().upper()
        quote_asset = str(row.get("quote_asset", "")).strip().upper()
        contract_type = str(row.get("contract_type", "")).strip().upper()
        return status in {"TRADING"} and quote_asset == "USDT" and contract_type == "PERPETUAL"

    @staticmethod
    def _canonical_symbol(row: dict) -> str:
        base_asset = str(row.get("base_asset", "")).strip().upper()
        quote_asset = str(row.get("quote_asset", "")).strip().upper()
        if base_asset and quote_asset:
            return f"{base_asset}{quote_asset}"
        return str(row.get("symbol", "")).strip().upper()

    def build_common_universe(self, binance_symbols: list[dict], bybit_symbols: list[dict]) -> list[SpreadSymbolRecord]:
        binance_map: dict[str, dict] = {}
        bybit_map: dict[str, dict] = {}

        for row in binance_symbols:
            if self._is_supported(row):
                binance_map[self._canonical_symbol(row)] = row

        for row in bybit_symbols:
            if self._is_supported(row):
                bybit_map[self._canonical_symbol(row)] = row

        common = sorted(set(binance_map) & set(bybit_map))
        return [
            SpreadSymbolRecord(
                canonical_symbol=canonical_symbol,
                base_asset=str(binance_map[canonical_symbol].get("base_asset", "")).upper(),
                quote_asset="USDT",
                contract_type="PERPETUAL",
                binance_symbol=str(binance_map[canonical_symbol].get("symbol", "")).upper(),
                bybit_symbol=str(bybit_map[canonical_symbol].get("symbol", "")).upper(),
            )
            for canonical_symbol in common
        ]
