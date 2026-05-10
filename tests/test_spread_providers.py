import asyncio

from core.exchanges.binance_spread_provider import BinanceSpreadProvider
from core.exchanges.bybit_spread_provider import BybitSpreadProvider


class _FakeFundingRate:
    def __init__(self, symbol: str, rate: float, mark_price: float):
        self.symbol = symbol
        self.rate = rate
        self.mark_price = mark_price


class _FakeAdapter:
    def __init__(self, funding_rows, market_rows):
        self._funding_rows = funding_rows
        self._market_rows = market_rows
        self.funding_calls = 0
        self.market_calls = 0
        self.orderbook_calls = []
        self.trade_calls = []

    async def get_funding_rates(self):
        self.funding_calls += 1
        return list(self._funding_rows)

    async def get_market_tickers(self):
        self.market_calls += 1
        return list(self._market_rows)

    async def connect_orderbook(self, symbol, callback):
        self.orderbook_calls.append(symbol)

    async def connect_market_trades(self, symbol, callback):
        self.trade_calls.append(symbol)


def test_binance_spread_provider_loads_symbols_and_fetches_bulk_snapshots():
    async def scenario():
        adapter = _FakeAdapter(
            [
                _FakeFundingRate("BTCUSDT", -0.0012, 65000.0),
                _FakeFundingRate("ETHUSDT", -0.0008, 2600.0),
                _FakeFundingRate("BTCUSDC", -0.0005, 65000.0),
            ],
            [
                {"symbol": "BTCUSDT", "last": 65002.0, "bid": 64995.0, "ask": 65005.0, "timestamp": 222},
                {"symbol": "ETHUSDT", "last": 2601.0, "bid": 2600.5, "ask": 2601.5, "timestamp": 333},
                {"symbol": "BTCUSDC", "last": 65001.0, "bid": 64994.0, "ask": 65006.0, "timestamp": 444},
            ],
        )
        provider = BinanceSpreadProvider(adapter)

        symbols = await provider.load_symbols()
        snapshots = await provider.fetch_all_snapshots()

        assert [row["symbol"] for row in symbols] == ["BTCUSDT", "ETHUSDT"]
        assert adapter.funding_calls == 1
        assert adapter.market_calls == 2
        assert adapter.orderbook_calls == []
        assert adapter.trade_calls == []
        assert snapshots["BTCUSDT"]["bid"] == 64995.0
        assert snapshots["BTCUSDT"]["ask"] == 65005.0
        assert snapshots["BTCUSDT"]["last"] == 65002.0
        assert snapshots["BTCUSDT"]["funding_rate"] == -0.0012
        assert snapshots["ETHUSDT"]["funding_rate"] == -0.0008
        assert "BTCUSDC" not in snapshots

    asyncio.run(scenario())


def test_bybit_spread_provider_filters_invalid_rows_from_bulk_snapshots():
    async def scenario():
        adapter = _FakeAdapter(
            [_FakeFundingRate("BTCUSDT", -0.0008, 65420.0)],
            [
                {"symbol": "BTCUSDT", "last": 65420.0, "bid": 65415.0, "ask": 65425.0, "timestamp": 222, "funding_rate": -0.0008},
                {"symbol": "ETHUSDT", "last": 2600.0, "bid": 0.0, "ask": 2602.0, "timestamp": 333},
                {"symbol": "XRPUSDT", "last": 0.5, "bid": 0.49, "ask": 0.0, "timestamp": 444},
            ],
        )
        provider = BybitSpreadProvider(adapter)

        await provider.load_symbols()
        snapshots = await provider.fetch_all_snapshots()

        assert list(snapshots) == ["BTCUSDT"]
        assert snapshots["BTCUSDT"]["funding_rate"] == -0.0008

    asyncio.run(scenario())


def test_binance_spread_provider_refreshes_cached_funding_between_bulk_polls():
    async def scenario():
        adapter = _FakeAdapter(
            [_FakeFundingRate("BTCUSDT", -0.0012, 65000.0)],
            [{"symbol": "BTCUSDT", "last": 65002.0, "bid": 64995.0, "ask": 65005.0, "timestamp": 222}],
        )
        provider = BinanceSpreadProvider(adapter)

        await provider.load_symbols()
        first = await provider.fetch_all_snapshots()

        adapter._funding_rows = [_FakeFundingRate("BTCUSDT", -0.0025, 65000.0)]
        second = await provider.fetch_all_snapshots()

        assert first["BTCUSDT"]["funding_rate"] == -0.0012
        assert second["BTCUSDT"]["funding_rate"] == -0.0025
        assert adapter.funding_calls == 2
        assert adapter.market_calls == 3

    asyncio.run(scenario())
