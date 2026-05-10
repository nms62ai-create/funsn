import asyncio

from core.exchanges.bybit import BybitAdapter


class _FakeResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status = status

    async def json(self):
        return self._payload

    async def text(self):
        return str(self._payload)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeSession:
    def __init__(self, response_map):
        self.response_map = response_map
        self.closed = False

    def get(self, url, params=None, timeout=None):
        key = (url, tuple(sorted((params or {}).items())))
        payload = self.response_map[key]
        return _FakeResponse(payload)


def test_get_funding_rates_returns_negative_linear_rates_only():
    async def scenario():
        adapter = BybitAdapter()
        adapter._session = _FakeSession({
            (
                f"{adapter.REST_BASE}/v5/market/tickers",
                (("category", "linear"),),
            ): {
                "retCode": 0,
                "result": {
                    "list": [
                        {
                            "symbol": "BTCUSDT",
                            "fundingRate": "-0.005",
                            "nextFundingTime": "1710000000000",
                            "markPrice": "64000.5",
                        },
                        {
                            "symbol": "ETHUSDT",
                            "fundingRate": "-0.001",
                            "nextFundingTime": "1710000001000",
                            "markPrice": "3200.25",
                        },
                        {
                            "symbol": "XRPUSDT",
                            "fundingRate": "0.0001",
                            "nextFundingTime": "1710000002000",
                            "markPrice": "0.55",
                        },
                    ]
                },
            }
        })

        rates = await adapter.get_funding_rates()

        assert [rate.symbol for rate in rates] == ["BTCUSDT", "ETHUSDT"]
        assert rates[0].exchange == "bybit"
        assert rates[0].mark_price == 64000.5

    asyncio.run(scenario())


def test_get_exchange_info_maps_tick_and_step_sizes():
    async def scenario():
        adapter = BybitAdapter()
        adapter._session = _FakeSession({
            (
                f"{adapter.REST_BASE}/v5/market/instruments-info",
                (("category", "linear"), ("symbol", "BTCUSDT")),
            ): {
                "retCode": 0,
                "result": {
                    "list": [
                        {
                            "symbol": "BTCUSDT",
                            "priceScale": "1",
                            "priceFilter": {"tickSize": "0.1"},
                            "lotSizeFilter": {"qtyStep": "0.001"},
                        }
                    ]
                },
            }
        })

        info = await adapter.get_exchange_info("BTCUSDT")

        assert info["tick_size"] == 0.1
        assert info["step_size"] == 0.001
        assert info["price_precision"] == 1

    asyncio.run(scenario())


def test_get_mark_price_reads_bybit_linear_ticker():
    async def scenario():
        adapter = BybitAdapter()
        adapter._session = _FakeSession({
            (
                f"{adapter.REST_BASE}/v5/market/tickers",
                (("category", "linear"), ("symbol", "BTCUSDT")),
            ): {
                "retCode": 0,
                "result": {
                    "list": [
                        {
                            "symbol": "BTCUSDT",
                            "markPrice": "64000.5",
                            "fundingRate": "-0.002",
                            "nextFundingTime": "1710000000000",
                        }
                    ]
                },
            }
        })

        mark_price = await adapter.get_mark_price("BTCUSDT")

        assert mark_price == 64000.5

    asyncio.run(scenario())
