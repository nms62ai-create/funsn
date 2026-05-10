import asyncio
from datetime import datetime, timedelta, timezone

from executor.trade_executor import TradeExecutor
from storage.models import EntryStrategy, OrderBookSnapshot, OrderResult, TradeTask


class _PostT0SafetyExchange:
    def __init__(self, exposures):
        self._exposures = list(exposures)
        self._exposure_idx = 0
        self.cancel_calls = 0
        self.market_close_calls = []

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
        self.cancel_calls += 1
        return True

    async def market_close(self, symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
        self.market_close_calls.append((symbol, side, quantity, suppress_reduceonly_reject_log))
        return OrderResult(order_id="m-1", status="FILLED", filled_price=1.0, filled_qty=quantity)

    async def get_order_status(self, symbol: str, order_id: str):
        return None

    async def get_symbol_exposure(self, symbol: str):
        if self._exposure_idx >= len(self._exposures):
            return self._exposures[-1] if self._exposures else {"open_orders": 0, "position_qty": 0.0}
        value = self._exposures[self._exposure_idx]
        self._exposure_idx += 1
        return value


def _task():
    return TradeTask(
        id="t-post-safety-1",
        exchange="binance",
        symbol="BTCUSDT",
        t0_time=datetime.now(timezone.utc) - timedelta(seconds=20),
        quantity=1.0,
        funding_rate=0.01,
        strategy=EntryStrategy.MID_SPREAD,
        leverage=5,
        tick_size=0.01,
    )


def test_post_t0_safety_logs_all_closed():
    async def scenario():
        logs = []

        async def log_cb(message: str, level: str):
            logs.append((message, level))

        exchange = _PostT0SafetyExchange([
            {"open_orders": 0, "position_qty": 0.0},
        ])
        executor = TradeExecutor(task=_task(), exchange=exchange, log_callback=log_cb)
        record = await executor.execute()

        assert record.status == "SUCCESS"
        assert exchange.cancel_calls >= 1
        assert any("Фандинг отработан, все задачи закрыты" in msg for msg, _ in logs)

    asyncio.run(scenario())


def test_post_t0_safety_force_closes_residuals():
    async def scenario():
        exchange = _PostT0SafetyExchange([
            {"open_orders": 1, "position_qty": -0.5},
            {"open_orders": 0, "position_qty": 0.0},
        ])
        executor = TradeExecutor(task=_task(), exchange=exchange)
        record = await executor.execute()

        assert record.status == "SUCCESS"
        assert exchange.cancel_calls >= 2
        assert exchange.market_close_calls == [("BTCUSDT", "BUY", 0.5, True)]

    asyncio.run(scenario())
