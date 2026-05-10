"""Funding-event observer for Binance Liquidity Catch history."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone

from storage.models import FundingEventObservation, FundingRate

logger = logging.getLogger(__name__)


class FundingEventObserver:
    """Builds and persists post-funding observations from public trade tape."""

    def __init__(self, db, min_funding_rate: float = -0.01):
        self._db = db
        self._min_funding_rate = float(min_funding_rate)

    def should_observe(self, rate: FundingRate) -> bool:
        return (
            str(rate.exchange or "").lower() == "binance"
            and float(rate.rate or 0.0) <= self._min_funding_rate
        )

    async def record_observation(
        self,
        rate: FundingRate,
        trades: list[dict],
    ) -> FundingEventObservation:
        observation = self.build_observation(rate, trades)
        await self._db.save_observation(observation)
        return observation

    def build_observation(
        self,
        rate: FundingRate,
        trades: list[dict],
    ) -> FundingEventObservation:
        t0_ms = int(rate.next_funding_time)
        reference_price = self._reference_price(trades, t0_ms) or float(rate.mark_price or 0.0)
        t0_time = datetime.fromtimestamp(t0_ms / 1000, tz=timezone.utc)
        windows = {}
        for seconds in (5, 15, 30, 60):
            windows[seconds] = self._window_metrics(
                trades=trades,
                t0_ms=t0_ms,
                reference_price=reference_price,
                funding_rate=rate.rate,
                window_ms=seconds * 1000,
            )

        observation = FundingEventObservation(
            exchange="binance",
            symbol=str(rate.symbol or "").upper(),
            t0_time=t0_time,
            funding_rate=float(rate.rate),
            reference_price=reference_price or None,
            created_at=datetime.now(timezone.utc),
        )
        for seconds, metrics in windows.items():
            setattr(observation, f"low_{seconds}s", metrics["low_price"])
            setattr(observation, f"low_{seconds}s_ms", metrics["low_ms"])
            setattr(observation, f"drop_{seconds}s_pct", metrics["drop_pct"])
            setattr(observation, f"drop_{seconds}s_multiple", metrics["drop_multiple"])
            setattr(observation, f"rebound_{seconds}s_high", metrics["rebound_high"])
            setattr(observation, f"rebound_{seconds}s_ms", metrics["rebound_ms"])
            setattr(observation, f"rebound_{seconds}s_pct", metrics["rebound_pct"])
            setattr(observation, f"rebound_{seconds}s_ratio", metrics["rebound_ratio"])
        return observation

    @staticmethod
    def _reference_price(trades: list[dict], t0_ms: int) -> float | None:
        before_t0 = [
            trade for trade in trades
            if int(trade.get("timestamp", 0) or 0) <= t0_ms
        ]
        if not before_t0:
            return None
        return float(before_t0[-1]["price"])

    @staticmethod
    def _window_metrics(
        *,
        trades: list[dict],
        t0_ms: int,
        reference_price: float,
        funding_rate: float,
        window_ms: int,
    ) -> dict:
        if reference_price <= 0:
            return {
                "low_price": None,
                "low_ms": None,
                "drop_pct": None,
                "drop_multiple": None,
                "rebound_high": None,
                "rebound_ms": None,
                "rebound_pct": None,
                "rebound_ratio": None,
            }

        in_window = [
            {
                "price": float(trade.get("price", 0) or 0),
                "timestamp": int(trade.get("timestamp", 0) or 0),
            }
            for trade in trades
            if t0_ms <= int(trade.get("timestamp", 0) or 0) <= t0_ms + window_ms
        ]
        if not in_window:
            return {
                "low_price": reference_price,
                "low_ms": 0,
                "drop_pct": 0.0,
                "drop_multiple": 0.0,
                "rebound_high": reference_price,
                "rebound_ms": 0,
                "rebound_pct": 0.0,
                "rebound_ratio": None,
            }

        low_trade = min(in_window, key=lambda trade: (trade["price"], trade["timestamp"]))
        low_price = low_trade["price"]
        low_ms = low_trade["timestamp"] - t0_ms
        drop_pct = (reference_price - low_price) / reference_price if reference_price > 0 else None
        drop_multiple = (
            (drop_pct / abs(float(funding_rate)))
            if drop_pct is not None and drop_pct > 0 and float(funding_rate) != 0
            else 0.0
        )

        rebound_candidates = [
            trade for trade in in_window
            if trade["timestamp"] >= low_trade["timestamp"]
        ]
        rebound_trade = max(rebound_candidates, key=lambda trade: (trade["price"], -trade["timestamp"]))
        rebound_high = rebound_trade["price"]
        rebound_ms = rebound_trade["timestamp"] - t0_ms
        rebound_pct = (
            (rebound_high - low_price) / low_price
            if low_price > 0 and rebound_high >= low_price
            else None
        )
        rebound_ratio = (
            (rebound_pct / drop_pct)
            if rebound_pct is not None and drop_pct is not None and drop_pct > 0
            else None
        )

        return {
            "low_price": low_price,
            "low_ms": low_ms,
            "drop_pct": drop_pct,
            "drop_multiple": drop_multiple,
            "rebound_high": rebound_high,
            "rebound_ms": rebound_ms,
            "rebound_pct": rebound_pct,
            "rebound_ratio": rebound_ratio,
        }


class FundingObservationService:
    """Background observer that captures public tape around qualifying funding events."""

    def __init__(
        self,
        db,
        exchanges: dict,
        *,
        observer: FundingEventObserver | None = None,
        pre_t0_seconds: float = 5.0,
        post_t0_seconds: float = 60.0,
    ):
        self._db = db
        self._exchanges = exchanges
        self._observer = observer or FundingEventObserver(db)
        self._pre_t0_seconds = float(pre_t0_seconds)
        self._post_t0_seconds = float(post_t0_seconds)
        self._tasks: dict[tuple[str, str, int], asyncio.Task] = {}
        self._completed_keys: set[tuple[str, str, int]] = set()

    async def handle_funding_rates(self, rates: list[FundingRate]):
        for rate in rates:
            if not self._observer.should_observe(rate):
                continue
            key = self._event_key(rate)
            if key in self._completed_keys or key in self._tasks:
                continue
            self._tasks[key] = asyncio.create_task(self._observe_event(rate, key))

    async def wait_for_all(self):
        if self._tasks:
            await asyncio.gather(*list(self._tasks.values()), return_exceptions=True)

    async def stop(self):
        tasks = list(self._tasks.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _observe_event(self, rate: FundingRate, key: tuple[str, str, int]):
        exchange_name, symbol, t0_ms = key
        trades: list[dict] = []
        exchange = self._exchanges.get(exchange_name)
        if exchange is None:
            self._tasks.pop(key, None)
            return

        connect_market_trades = getattr(exchange, "connect_market_trades", None)
        disconnect_market_trades = getattr(exchange, "disconnect_market_trades", None)
        if not callable(connect_market_trades) or not callable(disconnect_market_trades):
            self._tasks.pop(key, None)
            return

        async def on_trade(data: dict):
            trades.append({
                "price": float(data.get("price", 0) or 0),
                "timestamp": int(data.get("timestamp", 0) or 0),
                "side": data.get("side"),
            })

        try:
            await self._sleep_until_ms(t0_ms - int(self._pre_t0_seconds * 1000))
            await connect_market_trades(symbol, on_trade)
            await self._sleep_until_ms(t0_ms + int(self._post_t0_seconds * 1000))
            await self._observer.record_observation(rate, trades)
            self._completed_keys.add(key)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Funding observation failed for %s:%s @ %s: %s", exchange_name, symbol, t0_ms, exc)
        finally:
            try:
                await disconnect_market_trades(symbol)
            except Exception:
                pass
            self._tasks.pop(key, None)

    async def _sleep_until_ms(self, target_ms: int):
        while True:
            remaining_ms = int(target_ms) - int(time.time() * 1000)
            if remaining_ms <= 0:
                return
            await asyncio.sleep(min(remaining_ms / 1000.0, 0.5))

    @staticmethod
    def _event_key(rate: FundingRate) -> tuple[str, str, int]:
        return (
            str(rate.exchange or "").lower(),
            str(rate.symbol or "").upper(),
            int(rate.next_funding_time or 0),
        )
