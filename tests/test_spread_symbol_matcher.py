from backend.core.spread_symbol_matcher import SpreadSymbolMatcher
from backend.core.spread_symbol_registry import SpreadSymbolRegistry


def test_spread_symbol_matcher_builds_common_usdt_perpetual_universe():
    matcher = SpreadSymbolMatcher()

    binance_symbols = [
        {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "TRADING"},
        {"symbol": "ETHUSDT", "base_asset": "ETH", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "TRADING"},
        {"symbol": "BTCUSD_PERP", "base_asset": "BTC", "quote_asset": "USD", "contract_type": "PERPETUAL", "status": "TRADING"},
    ]
    bybit_symbols = [
        {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "Trading"},
        {"symbol": "XRPUSDT", "base_asset": "XRP", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "Trading"},
    ]

    records = matcher.build_common_universe(binance_symbols, bybit_symbols)

    assert len(records) == 1
    assert records[0].canonical_symbol == "BTCUSDT"
    assert records[0].binance_symbol == "BTCUSDT"
    assert records[0].bybit_symbol == "BTCUSDT"


def test_spread_symbol_registry_returns_only_active_symbols():
    matcher = SpreadSymbolMatcher()
    records = matcher.build_common_universe(
        [{"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "TRADING"}],
        [{"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT", "contract_type": "PERPETUAL", "status": "Trading"}],
    )
    records[0].is_active = False
    registry = SpreadSymbolRegistry(records)

    assert registry.get_active_symbols() == []
