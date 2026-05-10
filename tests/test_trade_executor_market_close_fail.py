import asyncio
from datetime import datetime, timedelta, timezone

from executor.trade_executor import TradeExecutor
from storage.models import EntryStrategy, OrderBookSnapshot, OrderResult, TradeTask


class _CloseFailExchange:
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
            return OrderResult(order_id="sell-1", status="FILLED", filled_price=price, filled_qty=quantity)
        return OrderResult(order_id="", status="ERROR")

    async def cancel_all_orders(self, symbol: str):
        return True

    async def market_close(self, symbol: str, side: str, quantity: float):
        return OrderResult(order_id="", status="ERROR")

    async def disconnect_orderbook(self, symbol: str):
        return None

    async def disconnect_user_data(self):
        return None


def test_trade_executor_marks_failed_when_market_close_fails():
    async def scenario():
        task = TradeTask(
            id="t-close-fail-1",
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=datetime.now(timezone.utc) - timedelta(seconds=1),
            quantity=1.0,
            funding_rate=0.01,
            strategy=EntryStrategy.MID_SPREAD,
            leverage=5,
            tick_size=0.01,
        )
        exchange = _CloseFailExchange()
        executor = TradeExecutor(task=task, exchange=exchange)

        record = await executor.execute()
        assert record.status == "FAILED"

    asyncio.run(scenario())
