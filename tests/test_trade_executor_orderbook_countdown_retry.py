import asyncio
from datetime import datetime, timedelta, timezone

from executor.trade_executor import TradeExecutor
from storage.models import EntryStrategy, OrderBookSnapshot, OrderResult, TradeTask


class _OrderbookCountdownRetryExchange:
    def __init__(self):
        self.orderbook_connect_calls = 0

    async def set_margin_type(self, symbol: str, margin_type: str):
        return True

    async def set_leverage(self, symbol: str, leverage: int):
        return True

    async def connect_orderbook(self, symbol: str, callback):
        self.orderbook_connect_calls += 1
        if self.orderbook_connect_calls >= 3:
            await callback(OrderBookSnapshot(
                best_bid=1.0,
                best_bid_qty=100.0,
                best_ask=1.1,
                best_ask_qty=100.0,
                timestamp=int(datetime.now(timezone.utc).timestamp() * 1000),
            ))

    async def disconnect_orderbook(self, symbol: str):
        return None

    async def connect_user_data(self, callback):
        return None

    async def disconnect_user_data(self):
        return None

    async def prepare_trading_channel(self, symbol: str):
        return None

    async def place_limit_order(self, symbol: str, side: str, price: float, quantity: float):
        return OrderResult(order_id=f"{side.lower()}-1", status="FILLED", filled_price=price, filled_qty=quantity)

    async def cancel_all_orders(self, symbol: str):
        return True

    async def market_close(self, symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
        return OrderResult(order_id="m-1", status="FILLED", filled_price=1.0, filled_qty=quantity)

    async def get_order_status(self, symbol: str, order_id: str):
        return None


def test_orderbook_countdown_retry_recovers_before_t0(monkeypatch):
    async def scenario():
        monkeypatch.setattr("executor.trade_executor.WARMUP_SECONDS", 0)

        task = TradeTask(
            id="t-ob-retry-1",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc) + timedelta(seconds=1.2),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        exchange = _OrderbookCountdownRetryExchange()
        executor = TradeExecutor(task=task, exchange=exchange)

        record = await executor.execute()

        assert exchange.orderbook_connect_calls >= 3
        assert record.status == "SUCCESS"

    asyncio.run(scenario())
