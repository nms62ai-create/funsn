import asyncio
from datetime import datetime, timedelta, timezone

from executor.trade_executor import TradeExecutor
from storage.models import EntryStrategy, OrderBookSnapshot, OrderResult, TradeTask


class _BuyTimeoutRecoveryExchange:
    def __init__(self):
        self.order_status_checks = 0
        self.market_close_calls = []
        self.cancel_calls = 0

    async def set_margin_type(self, symbol: str, margin_type: str):
        return True

    async def set_leverage(self, symbol: str, leverage: int):
        return True

    async def connect_orderbook(self, symbol: str, callback):
        await callback(OrderBookSnapshot(
            best_bid=1.0,
            best_bid_qty=100.0,
            best_ask=1.1,
            best_ask_qty=100.0,
            timestamp=int(datetime.now(timezone.utc).timestamp() * 1000),
        ))

    async def connect_user_data(self, callback):
        return None

    async def prepare_trading_channel(self, symbol: str):
        return None

    async def place_limit_order(self, symbol: str, side: str, price: float, quantity: float):
        if side == "SELL":
            return OrderResult(order_id="sell-1", status="FILLED", filled_price=1.0, filled_qty=quantity)
        return OrderResult(order_id="buy-1", status="NEW")

    async def get_order_status(self, symbol: str, order_id: str):
        self.order_status_checks += 1
        if order_id == "buy-1":
            return OrderResult(
                order_id=order_id,
                status="FILLED",
                filled_price=0.99,
                filled_qty=1.0,
                timestamp=int(datetime.now(timezone.utc).timestamp() * 1000),
            )
        return None

    async def cancel_all_orders(self, symbol: str):
        self.cancel_calls += 1
        return True

    async def market_close(self, symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
        self.market_close_calls.append((symbol, side, quantity))
        return OrderResult(order_id="m-1", status="FILLED", filled_price=0.99, filled_qty=quantity)

    async def disconnect_orderbook(self, symbol: str):
        return None

    async def disconnect_user_data(self):
        return None


class _BuyPartialTimeoutRecoveryExchange(_BuyTimeoutRecoveryExchange):
    async def get_order_status(self, symbol: str, order_id: str):
        self.order_status_checks += 1
        if order_id == "buy-1":
            return OrderResult(
                order_id=order_id,
                status="PARTIALLY_FILLED",
                filled_price=0.99,
                filled_qty=0.4,
                timestamp=int(datetime.now(timezone.utc).timestamp() * 1000),
            )
        return None


class _BuyPartialWeightedCloseExchange(_BuyPartialTimeoutRecoveryExchange):
    async def market_close(self, symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
        self.market_close_calls.append((symbol, side, quantity))
        return OrderResult(order_id="m-1", status="FILLED", filled_price=0.97, filled_qty=quantity)


class _BuyTimeoutWsMarketFillExchange(_BuyTimeoutRecoveryExchange):
    def __init__(self):
        super().__init__()
        self._user_callback = None

    async def connect_user_data(self, callback):
        self._user_callback = callback
        return None

    async def get_order_status(self, symbol: str, order_id: str):
        self.order_status_checks += 1
        return None

    async def market_close(self, symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
        self.market_close_calls.append((symbol, side, quantity))
        if self._user_callback:
            async def _emit_fill():
                await asyncio.sleep(0)
                await self._user_callback({
                    "e": "ORDER_TRADE_UPDATE",
                    "E": int(datetime.now(timezone.utc).timestamp() * 1000),
                    "o": {
                        "s": symbol,
                        "i": "m-1",
                        "c": "FSNPM-1",
                        "X": "FILLED",
                        "ap": "0.97",
                        "z": str(quantity),
                        "T": int(datetime.now(timezone.utc).timestamp() * 1000),
                    },
                })

            asyncio.create_task(_emit_fill())
        return OrderResult(order_id="m-1", status="NEW", client_order_id="FSNPM-1")


def _task():
    return TradeTask(
        id="t-buy-timeout-1",
        exchange="binance",
        symbol="BTCUSDT",
        t0_time=datetime.now(timezone.utc) - timedelta(seconds=1),
        quantity=1.0,
        funding_rate=0.01,
        strategy=EntryStrategy.MID_SPREAD,
        leverage=5,
        tick_size=0.01,
    )


def test_buy_timeout_recovers_via_rest_order_status(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.trade_executor.ORDER_TIMEOUT_SECONDS", 0.01)
        exchange = _BuyTimeoutRecoveryExchange()
        executor = TradeExecutor(task=_task(), exchange=exchange)

        record = await executor.execute()

        assert exchange.order_status_checks >= 1
        assert exchange.market_close_calls == []
        assert record.status == "SUCCESS"

    asyncio.run(scenario())


def test_buy_timeout_partial_fill_closes_only_remaining_qty(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.trade_executor.ORDER_TIMEOUT_SECONDS", 0.01)
        exchange = _BuyPartialTimeoutRecoveryExchange()
        executor = TradeExecutor(task=_task(), exchange=exchange)

        record = await executor.execute()

        assert exchange.order_status_checks >= 1
        assert exchange.market_close_calls == [("BTCUSDT", "BUY", 0.6)]
        assert record.status == "PARTIAL"

    asyncio.run(scenario())


def test_buy_timeout_partial_fill_uses_weighted_close_price(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.trade_executor.ORDER_TIMEOUT_SECONDS", 0.01)
        exchange = _BuyPartialWeightedCloseExchange()
        executor = TradeExecutor(task=_task(), exchange=exchange)

        record = await executor.execute()

        assert record.status == "PARTIAL"
        assert record.close_price == 0.978
        assert record.pnl == 0.02200000000000002

    asyncio.run(scenario())


def test_buy_timeout_market_close_uses_ws_fill_price_when_available(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.trade_executor.ORDER_TIMEOUT_SECONDS", 0.01)
        exchange = _BuyTimeoutWsMarketFillExchange()
        executor = TradeExecutor(task=_task(), exchange=exchange)

        record = await executor.execute()

        assert record.status == "PARTIAL"
        assert record.close_price == 0.97
        assert record.pnl == 0.030000000000000027

    asyncio.run(scenario())
