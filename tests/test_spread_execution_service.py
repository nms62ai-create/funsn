import asyncio
import logging
from datetime import datetime, timezone

from core.spread_execution import SpreadExecutionService
from storage.crypto import KeyVault
from storage.database import Database
from storage.spread_repository import SpreadRepository


class _FakeExchange:
    def __init__(self, name: str, mark_price: float):
        self.name = name
        self.mark_price = mark_price
        self.limit_orders = []
        self.market_orders = []
        self.market_closes = []
        self.leverage_calls = []
        self.margin_calls = []
        self._order_counter = 0
        self.exchange_info = {
            "tick_size": 0.01,
            "step_size": 0.001,
            "price_precision": 2,
            "quantity_precision": 3,
            "min_qty": 0.001,
        }

    @property
    def has_credentials(self) -> bool:
        return True

    async def set_leverage(self, symbol: str, leverage: int) -> bool:
        self.leverage_calls.append((symbol, leverage))
        return True

    async def set_margin_type(self, symbol: str, margin_type: str) -> bool:
        self.margin_calls.append((symbol, margin_type))
        return True

    async def place_limit_order(self, symbol: str, side: str, price: float, quantity: float):
        self._order_counter += 1
        order_id = f"{self.name}-limit-{self._order_counter}"
        self.limit_orders.append((symbol, side, price, quantity, order_id))
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "FILLED",
                "filled_price": price,
                "filled_qty": quantity,
            },
        )()

    async def get_order_status(self, symbol: str, order_id: str):
        for entry in self.limit_orders:
            if entry[4] == order_id:
                return type(
                    "OrderResult",
                    (),
                    {
                        "order_id": order_id,
                        "status": "FILLED",
                        "filled_price": entry[2],
                        "filled_qty": entry[3],
                    },
                )()
        return None

    async def get_mark_price(self, symbol: str):
        return self.mark_price

    async def get_exchange_info(self, symbol: str):
        return {"symbol": symbol, **self.exchange_info}

    async def place_market_order(self, symbol: str, side: str, quantity: float, reduce_only: bool = False):
        self._order_counter += 1
        order_id = f"{self.name}-market-{self._order_counter}"
        self.market_orders.append((symbol, side, quantity, reduce_only, order_id))
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "FILLED",
                "filled_price": self.mark_price,
                "filled_qty": quantity,
            },
        )()

    async def market_close(self, symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
        self._order_counter += 1
        order_id = f"{self.name}-close-{self._order_counter}"
        self.market_closes.append((symbol, side, quantity, order_id))
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "FILLED",
                "filled_price": self.mark_price,
                "filled_qty": quantity,
            },
        )()

    async def get_income_history(self, symbol: str, start_time_ms: int, limit: int = 100):
        if self.name == "binance":
            return [
                {"incomeType": "REALIZED_PNL", "income": "8.0"},
                {"incomeType": "COMMISSION", "income": "-0.8"},
            ]
        return [
            {"incomeType": "REALIZED_PNL", "income": "6.0"},
            {"incomeType": "COMMISSION", "income": "-0.7"},
        ]


class _PartialFillExchange(_FakeExchange):
    async def place_limit_order(self, symbol: str, side: str, price: float, quantity: float):
        self._order_counter += 1
        order_id = f"{self.name}-limit-{self._order_counter}"
        self.limit_orders.append((symbol, side, price, quantity, order_id))
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "PARTIALLY_FILLED",
                "filled_price": price,
                "filled_qty": quantity / 2,
            },
        )()


class _NoIncomeExchange(_FakeExchange):
    async def get_income_history(self, symbol: str, start_time_ms: int, limit: int = 100):
        return []


class _CloseFailOnceExchange(_FakeExchange):
    def __init__(self, name: str, mark_price: float):
        super().__init__(name, mark_price)
        self._close_attempts = 0

    async def place_market_order(self, symbol: str, side: str, quantity: float, reduce_only: bool = False):
        self._order_counter += 1
        order_id = f"{self.name}-market-{self._order_counter}"
        self.market_orders.append((symbol, side, quantity, reduce_only, order_id))
        if reduce_only:
            self._close_attempts += 1
            if self._close_attempts == 1:
                return type(
                    "OrderResult",
                    (),
                    {
                        "order_id": order_id,
                        "status": "ERROR",
                        "filled_price": None,
                        "filled_qty": 0.0,
                    },
                )()
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "FILLED",
                "filled_price": self.mark_price,
                "filled_qty": quantity,
            },
        )()


class _DeferredCloseExchange(_FakeExchange):
    def __init__(self, name: str, mark_price: float):
        super().__init__(name, mark_price)
        self._pending_close_orders = {}

    async def place_market_order(self, symbol: str, side: str, quantity: float, reduce_only: bool = False):
        self._order_counter += 1
        order_id = f"{self.name}-market-{self._order_counter}"
        self.market_orders.append((symbol, side, quantity, reduce_only, order_id))
        if reduce_only:
            self._pending_close_orders[order_id] = (symbol, quantity, 0)
            return type(
                "OrderResult",
                (),
                {
                    "order_id": order_id,
                    "status": "NEW",
                    "filled_price": None,
                    "filled_qty": 0.0,
                },
            )()
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "FILLED",
                "filled_price": self.mark_price,
                "filled_qty": quantity,
            },
        )()

    async def get_order_status(self, symbol: str, order_id: str):
        if order_id in self._pending_close_orders:
            tracked_symbol, quantity, checks = self._pending_close_orders[order_id]
            self._pending_close_orders[order_id] = (tracked_symbol, quantity, checks + 1)
            return type(
                "OrderResult",
                (),
                {
                    "order_id": order_id,
                    "status": "FILLED",
                    "filled_price": self.mark_price,
                    "filled_qty": quantity,
                },
            )()
        return await super().get_order_status(symbol, order_id)


class _NoPositionCloseExchange(_FakeExchange):
    async def place_market_order(self, symbol: str, side: str, quantity: float, reduce_only: bool = False):
        self._order_counter += 1
        order_id = f"{self.name}-market-{self._order_counter}"
        self.market_orders.append((symbol, side, quantity, reduce_only, order_id))
        if reduce_only:
            return type(
                "OrderResult",
                (),
                {
                    "order_id": order_id,
                    "status": "NO_POSITION",
                    "filled_price": None,
                    "filled_qty": 0.0,
                },
            )()
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "FILLED",
                "filled_price": self.mark_price,
                "filled_qty": quantity,
            },
        )()


class _ExposureClosedExchange(_FakeExchange):
    async def place_market_order(self, symbol: str, side: str, quantity: float, reduce_only: bool = False):
        self._order_counter += 1
        order_id = f"{self.name}-market-{self._order_counter}"
        self.market_orders.append((symbol, side, quantity, reduce_only, order_id))
        if reduce_only:
            return type(
                "OrderResult",
                (),
                {
                    "order_id": order_id,
                    "status": "NEW",
                    "filled_price": None,
                    "filled_qty": 0.0,
                },
            )()
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "FILLED",
                "filled_price": self.mark_price,
                "filled_qty": quantity,
            },
        )()

    async def get_order_status(self, symbol: str, order_id: str):
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "NEW",
                "filled_price": None,
                "filled_qty": 0.0,
            },
        )()

    async def get_symbol_exposure(self, symbol: str):
        return {
            "open_orders": 0,
            "position_qty": 0.0,
            "entry_price": 0.0,
        }


class _PartialCloseButFlatExposureExchange(_FakeExchange):
    async def place_market_order(self, symbol: str, side: str, quantity: float, reduce_only: bool = False):
        self._order_counter += 1
        order_id = f"{self.name}-market-{self._order_counter}"
        self.market_orders.append((symbol, side, quantity, reduce_only, order_id))
        if reduce_only:
            return type(
                "OrderResult",
                (),
                {
                    "order_id": order_id,
                    "status": "FILLED",
                    "filled_price": self.mark_price,
                    "filled_qty": quantity / 3,
                },
            )()
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "FILLED",
                "filled_price": self.mark_price,
                "filled_qty": quantity,
            },
        )()

    async def get_symbol_exposure(self, symbol: str):
        return {
            "open_orders": 0,
            "position_qty": 0.0,
            "entry_price": self.mark_price,
        }


class _LeverageRejectExchange(_FakeExchange):
    async def set_leverage(self, symbol: str, leverage: int) -> bool:
        self.leverage_calls.append((symbol, leverage))
        return False


class _OpeningExchange(_FakeExchange):
    def __init__(self, name: str, mark_price: float, *, fill_on_status_check: bool = False):
        super().__init__(name, mark_price)
        self.fill_on_status_check = fill_on_status_check
        self._status_checks = {}

    async def place_limit_order(self, symbol: str, side: str, price: float, quantity: float):
        self._order_counter += 1
        order_id = f"{self.name}-limit-{self._order_counter}"
        self.limit_orders.append((symbol, side, price, quantity, order_id))
        self._status_checks[order_id] = 0
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": "NEW",
                "filled_price": None,
                "filled_qty": 0.0,
            },
        )()

    async def get_order_status(self, symbol: str, order_id: str):
        for entry in self.limit_orders:
            if entry[4] != order_id:
                continue
            checks = self._status_checks.get(order_id, 0) + 1
            self._status_checks[order_id] = checks
            if self.fill_on_status_check and checks >= 1:
                return type(
                    "OrderResult",
                    (),
                    {
                        "order_id": order_id,
                        "status": "FILLED",
                        "filled_price": entry[2],
                        "filled_qty": entry[3],
                    },
                )()
            return type(
                "OrderResult",
                (),
                {
                    "order_id": order_id,
                    "status": "NEW",
                    "filled_price": None,
                    "filled_qty": 0.0,
                },
            )()
        return None


class _NoLegacyCloseExchange(_FakeExchange):
    async def market_close(self, symbol: str, side: str, quantity: float, suppress_reduceonly_reject_log: bool = False):
        raise AssertionError("spread execution should use place_market_order fast path instead of legacy market_close")


class _UserDataFillExchange(_FakeExchange):
    def __init__(
        self,
        name: str,
        mark_price: float,
        *,
        fill_delay_s: float = 0.0,
        initial_status: str = "NEW",
        final_status: str | None = "FILLED",
        fill_fraction: float = 1.0,
    ):
        super().__init__(name, mark_price)
        self.fill_delay_s = fill_delay_s
        self.initial_status = initial_status
        self.final_status = final_status
        self.fill_fraction = fill_fraction
        self.prepare_calls = []
        self.user_data_callbacks = []
        self.pending_orders = {}

    async def prepare_trading_channel(self, symbol: str):
        self.prepare_calls.append(symbol)
        return None

    async def connect_user_data(self, callback):
        self.user_data_callbacks.append(callback)
        return None

    async def disconnect_user_data(self, callback=None):
        if callback is None:
            self.user_data_callbacks = []
        elif callback in self.user_data_callbacks:
            self.user_data_callbacks.remove(callback)
        return None

    async def place_market_order(self, symbol: str, side: str, quantity: float, reduce_only: bool = False):
        self._order_counter += 1
        order_id = f"{self.name}-market-{self._order_counter}"
        client_order_id = f"{self.name}-client-{self._order_counter}"
        self.market_orders.append((symbol, side, quantity, reduce_only, order_id))
        filled_qty = quantity if str(self.initial_status).upper() == "FILLED" else 0.0
        filled_price = self.mark_price if filled_qty else None
        self.pending_orders[order_id] = {
            "symbol": symbol,
            "side": side,
            "quantity": quantity,
            "reduce_only": reduce_only,
            "client_order_id": client_order_id,
            "status": str(self.initial_status).upper(),
            "filled_qty": filled_qty,
            "filled_price": filled_price,
        }
        if self.final_status and str(self.initial_status).upper() != str(self.final_status).upper():
            asyncio.create_task(self._emit_fill_update(order_id))
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": str(self.initial_status).upper(),
                "filled_price": filled_price,
                "filled_qty": filled_qty,
                "client_order_id": client_order_id,
            },
        )()

    async def _emit_fill_update(self, order_id: str):
        await asyncio.sleep(self.fill_delay_s)
        order = self.pending_orders.get(order_id)
        if order is None:
            return
        final_status = str(self.final_status).upper()
        filled_qty = float(order["quantity"]) * float(self.fill_fraction) if final_status in {"FILLED", "PARTIALLY_FILLED"} else 0.0
        if final_status == "FILLED" and self.fill_fraction >= 1.0:
            filled_qty = float(order["quantity"])
        order["status"] = final_status
        order["filled_qty"] = filled_qty
        order["filled_price"] = self.mark_price if filled_qty > 0 else None
        payload = {
            "e": "ORDER_TRADE_UPDATE",
            "E": int(datetime.now(timezone.utc).timestamp() * 1000),
            "o": {
                "s": order["symbol"],
                "i": order_id,
                "c": order["client_order_id"],
                "X": final_status,
                "ap": str(order["filled_price"] or 0),
                "z": str(filled_qty),
                "T": int(datetime.now(timezone.utc).timestamp() * 1000),
            },
        }
        for callback in list(self.user_data_callbacks):
            await callback(payload)

    async def get_order_status(self, symbol: str, order_id: str):
        order = self.pending_orders.get(order_id)
        if order is None:
            return None
        return type(
            "OrderResult",
            (),
            {
                "order_id": order_id,
                "status": order["status"],
                "filled_price": order["filled_price"],
                "filled_qty": order["filled_qty"],
                "client_order_id": order["client_order_id"],
            },
        )()

    async def get_symbol_exposure(self, symbol: str):
        position_qty = 0.0
        for order in self.pending_orders.values():
            if order["symbol"] != symbol:
                continue
            if order["filled_qty"] <= 0:
                continue
            signed_qty = float(order["filled_qty"])
            if order["reduce_only"]:
                signed_qty *= -1 if str(order["side"]).upper() == "SELL" else 1
            else:
                signed_qty *= 1 if str(order["side"]).upper() == "BUY" else -1
            position_qty += signed_qty
        return {
            "open_orders": 0,
            "position_qty": position_qty,
            "entry_price": self.mark_price,
        }


class _FilledEventWithPartialQtyButFullExposureExchange(_UserDataFillExchange):
    async def get_symbol_exposure(self, symbol: str):
        for order in self.pending_orders.values():
            if order["symbol"] != symbol:
                continue
            if str(order["status"]).upper() == "FILLED" and not order["reduce_only"]:
                return {
                    "open_orders": 0,
                    "position_qty": float(order["quantity"]),
                    "entry_price": self.mark_price,
                }
        return await super().get_symbol_exposure(symbol)


class _SlowUserDataConnectExchange(_FakeExchange):
    def __init__(self, name: str, mark_price: float, *, connect_delay_s: float = 0.2):
        super().__init__(name, mark_price)
        self.connect_delay_s = connect_delay_s
        self.connect_calls = 0
        self.disconnect_calls = 0

    async def connect_user_data(self, callback):
        self.connect_calls += 1
        await asyncio.sleep(self.connect_delay_s)

    async def disconnect_user_data(self, callback=None):
        self.disconnect_calls += 1
        return None


class _DelayedUserDataFillExchange(_UserDataFillExchange):
    def __init__(self, name: str, mark_price: float, *, submit_delay_s: float, **kwargs):
        super().__init__(name, mark_price, **kwargs)
        self.submit_delay_s = submit_delay_s

    async def place_market_order(self, symbol: str, side: str, quantity: float, reduce_only: bool = False):
        await asyncio.sleep(self.submit_delay_s)
        return await super().place_market_order(symbol, side, quantity, reduce_only=reduce_only)


def test_spread_execution_service_opens_tracks_and_closes_position(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-execution.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _FakeExchange("binance", mark_price=65120.0)
        bybit = _FakeExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_order_type": "LIMIT",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_limit_price": 65000.0,
                "short_limit_price": 65080.0,
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        active = await service.get_active_positions()
        closed = await service.close_position(opened["id"])
        history = await service.get_position_history(limit=10)
        await db.close()

        assert opened["status"] == "OPEN"
        assert opened["legs"][0]["exchange"] == "binance"
        assert opened["legs"][1]["exchange"] == "bybit"
        assert len(active) == 1
        assert active[0]["gross_unrealized_pnl"] == 2.6
        assert active[0]["total_fees"] == 0.0
        assert active[0]["net_pnl"] == 2.6
        assert closed["status"] == "CLOSED"
        assert closed["realized_pnl"] == 14.0
        assert closed["total_fees"] == 1.5
        assert closed["net_pnl"] == 12.5
        assert len(history) == 1
        assert history[0]["id"] == opened["id"]
        assert history[0]["status"] == "CLOSED"
        assert history[0]["legs"][0]["close_order_id"].startswith("binance-market-")
        assert history[0]["legs"][1]["close_order_id"].startswith("bybit-market-")

    asyncio.run(scenario())


def test_spread_execution_service_auto_flattens_imbalanced_entry_and_moves_to_history(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-entry-error.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _FakeExchange("binance", mark_price=65120.0)
        bybit = _PartialFillExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "SELL_SPREAD",
            "entry_order_type": "LIMIT",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_limit_price": 65000.0,
                "short_limit_price": 65080.0,
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        active = await service.get_active_positions()
        history = await service.get_position_history(limit=10)
        await db.close()

        assert opened["status"] == "ERROR"
        assert opened["closed_at"] is not None
        assert opened["legs"][0]["close_order_id"].startswith("binance-market-")
        assert opened["legs"][1]["status"] == "ERROR"
        assert active == []
        assert len(history) == 1
        assert history[0]["status"] == "ERROR"

    asyncio.run(scenario())


def test_spread_execution_service_uses_price_fallback_when_income_history_is_empty(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-close-fallback.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _NoIncomeExchange("binance", mark_price=65120.0)
        bybit = _NoIncomeExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_order_type": "LIMIT",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_limit_price": 65000.0,
                "short_limit_price": 65080.0,
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        closed = await service.close_position(opened["id"])
        await db.close()

        assert closed["status"] == "CLOSED"
        assert closed["realized_pnl"] == 2.6
        assert closed["total_fees"] == 0.0
        assert closed["net_pnl"] == 2.6

    asyncio.run(scenario())


def test_spread_execution_service_recovers_close_failed_position(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-recover.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _FakeExchange("binance", mark_price=65120.0)
        bybit = _CloseFailOnceExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_order_type": "LIMIT",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_limit_price": 65000.0,
                "short_limit_price": 65080.0,
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        close_failed = await service.close_position(opened["id"])
        active_after_fail = await service.get_active_positions()
        recovered = await service.recover_position(opened["id"])
        history = await service.get_position_history(limit=10)
        await db.close()

        assert close_failed["status"] == "CLOSE_FAILED"
        assert len(active_after_fail) == 1
        assert active_after_fail[0]["status"] == "CLOSE_FAILED"
        assert active_after_fail[0]["legs"][1]["status"] == "ERROR"
        assert recovered["status"] == "CLOSED"
        assert recovered["legs"][1]["close_order_id"].startswith("bybit-market-")
        assert len(history) == 1
        assert history[0]["status"] == "CLOSED"

    asyncio.run(scenario())


def test_spread_execution_service_refreshes_pending_market_close_into_closed_history(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-close-refresh.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _DeferredCloseExchange("binance", mark_price=65120.0)
        bybit = _FakeExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_limit_price": 65000.0,
                "short_limit_price": 65080.0,
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        closing = await service.close_position(opened["id"])
        active_after_refresh = await service.get_active_positions()
        history = await service.get_position_history(limit=10)
        await db.close()

        assert closing["status"] == "CLOSED"
        assert active_after_refresh == []
        assert len(history) == 1
        assert history[0]["id"] == opened["id"]
        assert history[0]["status"] == "CLOSED"
        assert history[0]["legs"][0]["status"] == "CLOSED"
        assert history[0]["legs"][0]["close_order_id"].startswith("binance-market-")

    asyncio.run(scenario())


def test_spread_execution_service_treats_no_position_close_as_closed(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-close-no-position.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _NoPositionCloseExchange("binance", mark_price=65120.0)
        bybit = _FakeExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_limit_price": 65000.0,
                "short_limit_price": 65080.0,
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        closed = await service.close_position(opened["id"])
        active = await service.get_active_positions()
        history = await service.get_position_history(limit=10)
        await db.close()

        assert closed["status"] == "CLOSED"
        assert active == []
        assert len(history) == 1
        assert history[0]["status"] == "CLOSED"
        assert history[0]["legs"][0]["status"] == "CLOSED"

    asyncio.run(scenario())


def test_spread_execution_service_uses_symbol_exposure_to_finish_stuck_closing(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-close-exposure.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _ExposureClosedExchange("binance", mark_price=65120.0)
        bybit = _FakeExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_limit_price": 65000.0,
                "short_limit_price": 65080.0,
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        closing = await service.close_position(opened["id"])
        active = await service.get_active_positions()
        history = await service.get_position_history(limit=10)
        await db.close()

        assert closing["status"] == "CLOSED"
        assert active == []
        assert len(history) == 1
        assert history[0]["status"] == "CLOSED"
        assert history[0]["legs"][0]["status"] == "CLOSED"

    asyncio.run(scenario())


def test_spread_execution_service_rejects_invalid_entry_payload(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-invalid-entry.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": _FakeExchange("binance", 65120.0), "bybit": _FakeExchange("bybit", 64940.0)},
        )

        try:
            await service.open_position({
                "canonical_symbol": "BTCUSDT",
                "direction": "BUY_SPREAD",
                "entry_notional_usdt": 0.0,
                "legs": {
                    "long_exchange": "binance",
                    "short_exchange": "bybit",
                    "long_symbol": "BTCUSDT",
                    "short_symbol": "BTCUSDT",
                    "long_limit_price": 0.0,
                    "short_limit_price": 65080.0,
                    "long_quantity": 0.0,
                    "short_quantity": 0.01,
                    "leverage": 0,
                },
            })
        except ValueError as exc:
            message = str(exc)
        else:
            raise AssertionError("Expected ValueError for invalid spread payload")
        finally:
            await db.close()

        assert "notional" in message.lower()

    asyncio.run(scenario())


def test_spread_execution_service_rejects_unavailable_leverage_before_order_submit(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-invalid-leverage.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": _LeverageRejectExchange("binance", 65120.0), "bybit": _FakeExchange("bybit", 64940.0)},
        )

        try:
            await service.open_position({
                "canonical_symbol": "CHIPUSDT",
                "direction": "SELL_SPREAD",
                "entry_notional_usdt": 100.0,
                "legs": {
                    "long_exchange": "binance",
                    "short_exchange": "bybit",
                    "long_symbol": "CHIPUSDT",
                    "short_symbol": "CHIPUSDT",
                    "long_limit_price": 0.1234,
                    "short_limit_price": 0.1245,
                    "long_quantity": 810.37277147,
                    "short_quantity": 803.21285141,
                    "leverage": 10,
                },
            })
        except ValueError as exc:
            message = str(exc)
        else:
            raise AssertionError("Expected ValueError for rejected leverage")
        finally:
            await db.close()

        assert "leverage" in message.lower()

    asyncio.run(scenario())


def test_spread_execution_service_normalizes_entry_prices_and_quantities_per_exchange_rules(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-normalized-entry.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _FakeExchange("binance", 0.122)
        bybit = _FakeExchange("bybit", 0.125)
        binance.exchange_info = {
            "tick_size": 0.0001,
            "step_size": 1.0,
            "price_precision": 4,
            "quantity_precision": 0,
            "min_qty": 1.0,
        }
        bybit.exchange_info = {
            "tick_size": 0.0005,
            "step_size": 0.1,
            "price_precision": 4,
            "quantity_precision": 1,
            "min_qty": 0.1,
        }
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "CHIPUSDT",
            "direction": "SELL_SPREAD",
            "entry_order_type": "LIMIT",
            "entry_notional_usdt": 100.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "CHIPUSDT",
                "short_symbol": "CHIPUSDT",
                "long_limit_price": 0.123456,
                "short_limit_price": 0.124987,
                "long_quantity": 810.37277147,
                "short_quantity": 803.21285141,
                "leverage": 3,
            },
        })
        await db.close()

        assert opened["status"] == "OPEN"
        assert binance.limit_orders[0][2] == 0.1234
        assert binance.limit_orders[0][3] == 810.0
        assert bybit.limit_orders[0][2] == 0.1245
        assert bybit.limit_orders[0][3] == 803.2
        assert opened["legs"][0]["entry_limit_price"] == 0.1234
        assert opened["legs"][0]["target_quantity"] == 810.0
        assert opened["legs"][1]["entry_limit_price"] == 0.1245
        assert opened["legs"][1]["target_quantity"] == 803.2

    asyncio.run(scenario())


def test_spread_execution_service_keeps_new_limit_orders_active_as_opening(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-opening-entry.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _OpeningExchange("binance", 0.122)
        bybit = _OpeningExchange("bybit", 0.125)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "PIEVERSEUSDT",
            "direction": "SELL_SPREAD",
            "entry_order_type": "LIMIT",
            "entry_notional_usdt": 100.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "PIEVERSEUSDT",
                "short_symbol": "PIEVERSEUSDT",
                "long_limit_price": 0.1234,
                "short_limit_price": 0.1245,
                "long_quantity": 810.0,
                "short_quantity": 803.2,
                "leverage": 5,
            },
        })
        active = await service.get_active_positions()
        history = await service.get_position_history(limit=10)
        await db.close()

        assert opened["status"] == "OPENING"
        assert opened["closed_at"] is None
        assert opened["legs"][0]["status"] == "OPENING"
        assert opened["legs"][1]["status"] == "OPENING"
        assert len(active) == 1
        assert active[0]["status"] == "OPENING"
        assert history == []

    asyncio.run(scenario())


def test_spread_execution_service_refreshes_opening_orders_into_open_position(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-opening-refresh.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _OpeningExchange("binance", 0.122, fill_on_status_check=True)
        bybit = _OpeningExchange("bybit", 0.125, fill_on_status_check=True)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "PIEVERSEUSDT",
            "direction": "SELL_SPREAD",
            "entry_order_type": "LIMIT",
            "entry_notional_usdt": 100.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "PIEVERSEUSDT",
                "short_symbol": "PIEVERSEUSDT",
                "long_limit_price": 0.1234,
                "short_limit_price": 0.1245,
                "long_quantity": 810.0,
                "short_quantity": 803.2,
                "leverage": 5,
            },
        })
        active = await service.get_active_positions()
        await db.close()

        assert opened["status"] == "OPENING"
        assert len(active) == 1
        assert active[0]["status"] == "OPEN"
        assert active[0]["legs"][0]["status"] == "OPEN"
        assert active[0]["legs"][1]["status"] == "OPEN"

    asyncio.run(scenario())


def test_spread_execution_service_opens_market_position_by_default(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-entry.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _FakeExchange("binance", mark_price=0.122)
        bybit = _FakeExchange("bybit", mark_price=0.125)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "PIEVERSEUSDT",
            "direction": "SELL_SPREAD",
            "entry_notional_usdt": 100.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "PIEVERSEUSDT",
                "short_symbol": "PIEVERSEUSDT",
                "long_quantity": 810.0,
                "short_quantity": 803.2,
                "leverage": 5,
            },
        })
        await db.close()

        assert opened["status"] == "OPEN"
        assert binance.limit_orders == []
        assert bybit.limit_orders == []
        assert binance.market_orders[0][3] is False
        assert bybit.market_orders[0][3] is False

    asyncio.run(scenario())


def test_spread_execution_service_uses_fast_market_order_path_for_close(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-close.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _NoLegacyCloseExchange("binance", mark_price=65120.0)
        bybit = _NoLegacyCloseExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        closed = await service.close_position(opened["id"])
        await db.close()

        assert closed["status"] == "CLOSED"
        assert binance.market_orders[-1][3] is True
        assert bybit.market_orders[-1][3] is True

    asyncio.run(scenario())


def test_spread_execution_service_confirms_market_entry_without_trading_channel_prewarm(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-confirmed-open.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _UserDataFillExchange("binance", mark_price=65120.0, fill_delay_s=0.01)
        bybit = _UserDataFillExchange("bybit", mark_price=64940.0, fill_delay_s=0.01)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        await db.close()

        assert opened["status"] == "OPEN"
        assert binance.prepare_calls == []
        assert bybit.prepare_calls == []
        assert binance.user_data_callbacks == []
        assert bybit.user_data_callbacks == []

    asyncio.run(scenario())


def test_spread_execution_service_does_not_wait_for_slow_user_data_before_market_entry(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-open-no-user-data-block.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _SlowUserDataConnectExchange("binance", mark_price=65120.0)
        bybit = _SlowUserDataConnectExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await asyncio.wait_for(service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        }), timeout=0.1)
        await db.close()

        assert opened["status"] == "OPEN"
        assert binance.market_orders
        assert bybit.market_orders

    asyncio.run(scenario())


def test_spread_execution_service_still_confirms_market_entry_when_submit_exceeds_sync_window(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-open-submit-over-window.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _DelayedUserDataFillExchange("binance", mark_price=65120.0, submit_delay_s=0.06, fill_delay_s=0.01)
        bybit = _DelayedUserDataFillExchange("bybit", mark_price=64940.0, submit_delay_s=0.06, fill_delay_s=0.01)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        await db.close()

        assert opened["status"] == "OPEN"

    asyncio.run(scenario())


def test_spread_execution_service_hedges_filled_leg_when_peer_not_confirmed_in_sync_window(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-open-timeout.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _UserDataFillExchange("binance", mark_price=65120.0, fill_delay_s=0.01)
        bybit = _UserDataFillExchange("bybit", mark_price=64940.0, final_status=None)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        history = await service.get_position_history(limit=10)
        await db.close()

        assert opened["status"] == "ERROR"
        assert len(history) == 1
        assert binance.market_orders[-1][3] is True
        assert bybit.market_orders[-1][3] is False

    asyncio.run(scenario())


def test_spread_execution_service_treats_partial_market_entry_as_error_and_flattens(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-partial-open.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _UserDataFillExchange("binance", mark_price=65120.0, fill_delay_s=0.01)
        bybit = _UserDataFillExchange(
            "bybit",
            mark_price=64940.0,
            fill_delay_s=0.01,
            final_status="PARTIALLY_FILLED",
            fill_fraction=0.4,
        )
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        history = await service.get_position_history(limit=10)
        await db.close()

        assert opened["status"] == "ERROR"
        assert len(history) == 1
        assert binance.market_orders[-1][3] is True
        assert bybit.market_orders[-1][3] is True

    asyncio.run(scenario())


def test_spread_execution_service_confirms_filled_entry_when_event_qty_is_partial_but_exposure_is_full(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-open-filled-event-partial-qty.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _UserDataFillExchange("binance", mark_price=65120.0, fill_delay_s=0.01)
        bybit = _FilledEventWithPartialQtyButFullExposureExchange(
            "bybit",
            mark_price=64940.0,
            fill_delay_s=0.01,
            final_status="FILLED",
            fill_fraction=0.2,
        )
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        await db.close()

        assert opened["status"] == "OPEN"

    asyncio.run(scenario())


def test_spread_execution_service_skips_trading_channel_prewarm_for_market_close(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-close-no-prewarm.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _UserDataFillExchange("binance", mark_price=65120.0, fill_delay_s=0.01)
        bybit = _UserDataFillExchange("bybit", mark_price=64940.0, fill_delay_s=0.01)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        closed = await service.close_position(opened["id"])
        await db.close()

        assert closed["status"] == "CLOSED"
        assert binance.prepare_calls == []
        assert bybit.prepare_calls == []

    asyncio.run(scenario())


def test_spread_execution_service_confirms_market_close_without_waiting_for_refresh_loop(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-close-confirmed.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _UserDataFillExchange("binance", mark_price=65120.0, fill_delay_s=0.01)
        bybit = _UserDataFillExchange("bybit", mark_price=64940.0, fill_delay_s=0.01)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        closed = await service.close_position(opened["id"])
        active = await service.get_active_positions()
        history = await service.get_position_history(limit=10)
        await db.close()

        assert closed["status"] == "CLOSED"
        assert active == []
        assert len(history) == 1
        assert history[0]["status"] == "CLOSED"

    asyncio.run(scenario())


def test_spread_execution_service_still_confirms_market_close_when_submit_exceeds_sync_window(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-close-submit-over-window.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _DelayedUserDataFillExchange("binance", mark_price=65120.0, submit_delay_s=0.06, fill_delay_s=0.01)
        bybit = _DelayedUserDataFillExchange("bybit", mark_price=64940.0, submit_delay_s=0.06, fill_delay_s=0.01)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        closed = await service.close_position(opened["id"])
        await db.close()

        assert closed["status"] == "CLOSED"

    asyncio.run(scenario())


def test_spread_execution_service_does_not_wait_for_slow_user_data_before_market_close(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-close-no-user-data-block.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _SlowUserDataConnectExchange("binance", mark_price=65120.0)
        bybit = _SlowUserDataConnectExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await asyncio.wait_for(service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        }), timeout=0.1)
        closed = await asyncio.wait_for(service.close_position(opened["id"]), timeout=0.1)
        await db.close()

        assert closed["status"] == "CLOSED"
        assert binance.market_orders[-1][3] is True
        assert bybit.market_orders[-1][3] is True

    asyncio.run(scenario())


def test_spread_execution_service_logs_trace_timeline_for_market_open_and_close(tmp_path, caplog):
    async def scenario():
        db = Database(tmp_path / "spread-market-logging.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _UserDataFillExchange("binance", mark_price=65120.0, fill_delay_s=0.01)
        bybit = _UserDataFillExchange("bybit", mark_price=64940.0, fill_delay_s=0.01)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        with caplog.at_level(logging.INFO, logger="core.spread_execution"):
            opened = await asyncio.wait_for(service.open_position({
                "canonical_symbol": "BTCUSDT",
                "direction": "BUY_SPREAD",
                "client_trace_id": "trace-open-close-1",
                "client_clicked_at_ms": 1776713000123,
                "entry_notional_usdt": 1000.0,
                "legs": {
                    "long_exchange": "binance",
                    "short_exchange": "bybit",
                    "long_symbol": "BTCUSDT",
                    "short_symbol": "BTCUSDT",
                    "long_quantity": 0.01,
                    "short_quantity": 0.01,
                    "leverage": 3,
                },
            }), timeout=1.0)
            await asyncio.wait_for(service.close_position(
                opened["id"],
                trace_id="trace-open-close-1-close",
                client_clicked_at_ms=1776713001123,
            ), timeout=1.0)
        await db.close()

        assert "SPREAD_EXECUTION_OPEN_START trace_id=trace-open-close-1" in caplog.text
        assert "SPREAD_EXECUTION_ENTRY_SUBMIT_START trace_id=trace-open-close-1 leg=LONG exchange=binance symbol=BTCUSDT" in caplog.text
        assert "SPREAD_EXECUTION_ENTRY_SUBMIT_RESULT trace_id=trace-open-close-1 leg=SHORT exchange=bybit symbol=BTCUSDT" in caplog.text
        assert "SPREAD_EXECUTION_ENTRY_CONFIRM_RESULT trace_id=trace-open-close-1 leg=LONG exchange=binance symbol=BTCUSDT" in caplog.text
        assert "SPREAD_EXECUTION_OPEN_FINAL trace_id=trace-open-close-1 position_id=" in caplog.text
        assert "SPREAD_EXECUTION_CLOSE_START trace_id=trace-open-close-1-close position_id=" in caplog.text
        assert "SPREAD_EXECUTION_CLOSE_SUBMIT_RESULT trace_id=trace-open-close-1-close leg=SHORT exchange=bybit symbol=BTCUSDT" in caplog.text
        assert "SPREAD_EXECUTION_CLOSE_CONFIRM_RESULT trace_id=trace-open-close-1-close leg=LONG exchange=binance symbol=BTCUSDT" in caplog.text
        assert "SPREAD_EXECUTION_CLOSE_FINAL trace_id=trace-open-close-1-close position_id=" in caplog.text
        assert "elapsed_ms=" in caplog.text

    asyncio.run(scenario())


def test_spread_execution_service_uses_exposure_to_finish_market_close_immediately(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-close-exposure-confirmed.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _ExposureClosedExchange("binance", mark_price=65120.0)
        bybit = _ExposureClosedExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_limit_price": 65000.0,
                "short_limit_price": 65080.0,
                "long_quantity": 0.01,
                "short_quantity": 0.01,
                "leverage": 3,
            },
        })
        closed = await service.close_position(opened["id"])
        await db.close()

        assert closed["status"] == "CLOSED"

    asyncio.run(scenario())


def test_spread_execution_service_treats_partial_close_fill_as_closed_when_exposure_is_flat(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-market-close-partial-but-flat.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)
        binance = _PartialCloseButFlatExposureExchange("binance", mark_price=65120.0)
        bybit = _PartialCloseButFlatExposureExchange("bybit", mark_price=64940.0)
        service = SpreadExecutionService(
            repository=repo,
            exchanges={"binance": binance, "bybit": bybit},
            entry_sync_window_ms=50,
            execution_poll_interval_ms=5,
        )

        opened = await service.open_position({
            "canonical_symbol": "BTCUSDT",
            "direction": "BUY_SPREAD",
            "entry_notional_usdt": 1000.0,
            "legs": {
                "long_exchange": "binance",
                "short_exchange": "bybit",
                "long_symbol": "BTCUSDT",
                "short_symbol": "BTCUSDT",
                "long_quantity": 0.03,
                "short_quantity": 0.03,
                "leverage": 3,
            },
        })
        closed = await service.close_position(opened["id"])
        await db.close()

        assert closed["status"] == "CLOSED"

    asyncio.run(scenario())
