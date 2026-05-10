"""Funding rate monitor — periodically collects negative funding rates from all exchanges."""

import asyncio
import logging
from typing import Callable, Any

from core.exchange_base import ExchangeAdapter
from storage.models import FundingRate
from config import FUNDING_POLL_INTERVAL, DEFAULT_FUNDING_THRESHOLD

logger = logging.getLogger(__name__)


class FundingMonitor:
    """Periodically polls funding rates from all connected exchanges,
    filters for negative values, and pushes updates to subscribers.
    """

    def __init__(self, exchanges: dict[str, ExchangeAdapter]):
        self._exchanges = exchanges
        self._threshold = DEFAULT_FUNDING_THRESHOLD
        self._cache: list[FundingRate] = []
        self._latest_rates: dict[tuple[str, str], FundingRate] = {}
        self._subscribers: list[Callable[[list[FundingRate]], Any]] = []
        self._running = False
        self._task: asyncio.Task | None = None

    @property
    def threshold(self) -> float:
        return self._threshold

    def set_threshold(self, threshold: float):
        """Update the minimum funding rate filter threshold (e.g. -0.004 for -0.4%)."""
        self._threshold = threshold
        logger.info(f"Funding threshold updated: {threshold * 100:.2f}%")

    def subscribe(self, callback: Callable[[list[FundingRate]], Any]):
        """Register a callback to receive funding rate updates."""
        self._subscribers.append(callback)

    def unsubscribe(self, callback: Callable):
        """Remove a subscriber."""
        self._subscribers = [s for s in self._subscribers if s != callback]

    def get_current_rates(self) -> list[FundingRate]:
        """Return the last cached funding rates."""
        return list(self._cache)

    def get_latest_rate(self, exchange: str, symbol: str) -> float | None:
        """Return the latest real funding rate for an exchange/symbol pair."""
        key = (str(exchange or "").strip().lower(), str(symbol or "").strip().upper())
        row = self._latest_rates.get(key)
        if not row:
            return None
        return row.rate

    def get_exchanges_status(self) -> list[dict]:
        """Return connection status for all exchanges."""
        return [ex.get_status() for ex in self._exchanges.values()]

    async def start(self):
        """Start the periodic polling loop."""
        self._running = True
        self._task = asyncio.create_task(self._poll_loop())
        logger.info("Funding monitor started")

    async def stop(self):
        """Stop the polling loop."""
        self._running = False
        if self._task:
            self._task.cancel()
            self._task = None
        logger.info("Funding monitor stopped")

    async def _poll_loop(self):
        """Main polling loop — runs every FUNDING_POLL_INTERVAL seconds."""
        while self._running:
            try:
                await self._poll_once()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Funding poll error: {e}")

            await asyncio.sleep(FUNDING_POLL_INTERVAL)

    async def _poll_once(self):
        """Poll all exchanges once and notify subscribers."""
        all_rates: list[FundingRate] = []

        # Poll all exchanges concurrently
        tasks = {}
        for name, exchange in self._exchanges.items():
            if exchange.is_connected:
                tasks[name] = asyncio.create_task(
                    asyncio.wait_for(exchange.get_funding_rates(), timeout=10.0)
                )

        for name, task in tasks.items():
            try:
                rates = await task
                all_rates.extend(rates)
                logger.debug(f"Got {len(rates)} negative rates from {name}")
            except Exception as e:
                logger.error(f"Error getting rates from {name}: {e}")

        self._latest_rates = {
            (str(rate.exchange or "").strip().lower(), str(rate.symbol or "").strip().upper()): rate
            for rate in all_rates
        }

        # Filter by threshold
        filtered = [r for r in all_rates if r.rate <= self._threshold]

        # Sort by rate (most negative first)
        filtered.sort(key=lambda r: r.rate)

        self._cache = filtered

        # Notify subscribers
        for callback in self._subscribers:
            try:
                await callback(filtered)
            except Exception as e:
                logger.error(f"Subscriber notification error: {e}")

    async def poll_now(self) -> list[FundingRate]:
        """Force an immediate poll and return results."""
        await self._poll_once()
        return self._cache
