"""Spread scanner orchestration service."""

import asyncio
import logging
from datetime import datetime, timezone
from statistics import mean, pstdev

from storage.spread_models import SpreadSnapshot

from core.spread_metrics import (
    calculate_executable_spread_long_binance_short_bybit_pct,
    calculate_executable_spread_long_bybit_short_binance_pct,
    calculate_raw_spread,
)

logger = logging.getLogger(__name__)


class SpreadMonitor:
    SPREAD_TYPE = "executable"
    POSITIVE_DIRECTION = "LONG_BINANCE_SHORT_BYBIT"
    NEGATIVE_DIRECTION = "LONG_BYBIT_SHORT_BINANCE"
    POSITIVE_ACTION = "SELL_SPREAD"
    NEGATIVE_ACTION = "BUY_SPREAD"

    def __init__(
        self,
        repository,
        matcher,
        tracker,
        aggregator,
        binance_provider,
        bybit_provider,
        threshold_pct: float = 0.6,
        poll_interval_seconds: float = 10.0,
    ):
        self._repository = repository
        self._matcher = matcher
        self._tracker = tracker
        self._aggregator = aggregator
        self._binance_provider = binance_provider
        self._bybit_provider = bybit_provider
        self.threshold_pct = float(threshold_pct)
        self.poll_interval_seconds = float(poll_interval_seconds)
        self._universe = []
        self._latest_snapshots: dict[str, SpreadSnapshot] = {}
        self._started = False
        self._poll_task: asyncio.Task | None = None

    @property
    def is_started(self) -> bool:
        return self._started

    @classmethod
    def _event_key(cls, canonical_symbol: str, direction: str) -> tuple[str, str, str]:
        return (canonical_symbol, cls.SPREAD_TYPE, direction)

    @staticmethod
    def _utc_now() -> datetime:
        return datetime.now(timezone.utc)

    async def _persist_event_if_qualified(self, event) -> None:
        if event and event.qualified_at:
            await self._repository.save_event(event)

    async def _clear_symbol_state(self, canonical_symbol: str, observed_at) -> None:
        self._latest_snapshots.pop(canonical_symbol, None)
        positive_event = self._tracker.update(
            key=self._event_key(canonical_symbol, self.POSITIVE_DIRECTION),
            spread_pct=float("-inf"),
            threshold_pct=self.threshold_pct,
            observed_at=observed_at,
        )
        negative_event = self._tracker.update(
            key=self._event_key(canonical_symbol, self.NEGATIVE_DIRECTION),
            spread_pct=float("-inf"),
            threshold_pct=self.threshold_pct,
            observed_at=observed_at,
        )
        await self._persist_event_if_qualified(positive_event)
        await self._persist_event_if_qualified(negative_event)

    async def _poll_loop(self) -> None:
        try:
            while True:
                try:
                    await self.refresh_once(observed_at=self._utc_now())
                except Exception:
                    logger.exception("Spread monitor refresh failed")
                await asyncio.sleep(self.poll_interval_seconds)
        except asyncio.CancelledError:
            raise

    async def start(self) -> None:
        if self._started:
            return
        self.threshold_pct = await self._repository.get_threshold(default=self.threshold_pct)
        binance_symbols = await self._binance_provider.load_symbols()
        bybit_symbols = await self._bybit_provider.load_symbols()
        self._universe = self._matcher.build_common_universe(binance_symbols, bybit_symbols)
        await self._repository.upsert_symbol_map(self._universe)
        self._started = True
        if self.poll_interval_seconds > 0:
            self._poll_task = asyncio.create_task(self._poll_loop())

    async def stop(self) -> None:
        if self._poll_task is not None and not self._poll_task.done():
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
        self._poll_task = None
        self._started = False

    def get_latest_snapshot(self, canonical_symbol: str) -> SpreadSnapshot | None:
        return self._latest_snapshots.get(str(canonical_symbol or "").upper())

    async def refresh_once(self, observed_at=None) -> list[SpreadSnapshot]:
        if not self._started:
            return []
        observed_at = observed_at or self._utc_now()
        snapshots: list[SpreadSnapshot] = []
        binance_snapshots = await self._binance_provider.fetch_all_snapshots()
        bybit_snapshots = await self._bybit_provider.fetch_all_snapshots()
        synced_count = 0
        above_threshold_count = 0

        for record in self._universe:
            binance_market = binance_snapshots.get(record.binance_symbol or "")
            bybit_market = bybit_snapshots.get(record.bybit_symbol or "")
            if not binance_market or not bybit_market:
                await self._clear_symbol_state(record.canonical_symbol, observed_at)
                continue
            synced_count += 1

            raw_spread_abs, raw_spread_pct = calculate_raw_spread(
                binance_market["last"],
                bybit_market["last"],
            )
            exec_lb_sb = calculate_executable_spread_long_binance_short_bybit_pct(
                buy_ask=binance_market["ask"],
                sell_bid=bybit_market["bid"],
            )
            exec_lby_sbn = calculate_executable_spread_long_bybit_short_binance_pct(
                buy_ask=bybit_market["ask"],
                sell_bid=binance_market["bid"],
            )
            snapshot = SpreadSnapshot(
                canonical_symbol=record.canonical_symbol,
                timestamp=observed_at,
                binance_symbol=record.binance_symbol or "",
                bybit_symbol=record.bybit_symbol or "",
                binance_last=binance_market["last"],
                bybit_last=bybit_market["last"],
                binance_bid=binance_market["bid"],
                binance_ask=binance_market["ask"],
                bybit_bid=bybit_market["bid"],
                bybit_ask=bybit_market["ask"],
                raw_spread_abs=raw_spread_abs,
                raw_spread_pct=raw_spread_pct,
                exec_long_binance_short_bybit_pct=exec_lb_sb,
                exec_long_bybit_short_binance_pct=exec_lby_sbn,
                binance_funding=binance_market.get("funding_rate"),
                bybit_funding=bybit_market.get("funding_rate"),
            )
            self._latest_snapshots[record.canonical_symbol] = snapshot
            snapshots.append(snapshot)
            if exec_lb_sb >= self.threshold_pct or exec_lby_sbn >= self.threshold_pct:
                above_threshold_count += 1

            candles = self._aggregator.add_snapshot(snapshot)
            await self._repository.upsert_candles(list(candles.values()))

            positive_event = self._tracker.update(
                key=self._event_key(record.canonical_symbol, self.POSITIVE_DIRECTION),
                spread_pct=exec_lb_sb,
                threshold_pct=self.threshold_pct,
                observed_at=observed_at,
            )
            negative_event = self._tracker.update(
                key=self._event_key(record.canonical_symbol, self.NEGATIVE_DIRECTION),
                spread_pct=exec_lby_sbn,
                threshold_pct=self.threshold_pct,
                observed_at=observed_at,
            )
            await self._persist_event_if_qualified(positive_event)
            await self._persist_event_if_qualified(negative_event)

        logger.debug(
            "Spread poll: universe=%s synced=%s above_threshold=%s qualified=%s threshold=%.3f",
            len(self._universe),
            synced_count,
            above_threshold_count,
            len(await self.get_overview()),
            self.threshold_pct,
        )
        return snapshots

    async def set_threshold(self, value: float) -> None:
        self.threshold_pct = float(value)
        await self._repository.set_threshold(self.threshold_pct)
        for canonical_symbol, snapshot in list(self._latest_snapshots.items()):
            positive_event = self._tracker.update(
                key=self._event_key(canonical_symbol, self.POSITIVE_DIRECTION),
                spread_pct=snapshot.exec_long_binance_short_bybit_pct,
                threshold_pct=self.threshold_pct,
                observed_at=snapshot.timestamp,
            )
            negative_event = self._tracker.update(
                key=self._event_key(canonical_symbol, self.NEGATIVE_DIRECTION),
                spread_pct=snapshot.exec_long_bybit_short_binance_pct,
                threshold_pct=self.threshold_pct,
                observed_at=snapshot.timestamp,
            )
            await self._persist_event_if_qualified(positive_event)
            await self._persist_event_if_qualified(negative_event)

    @staticmethod
    def _get_event_magnitude(event) -> float:
        if event is None:
            return float("-inf")
        return float(getattr(event, "latest_spread_pct", float("-inf")))

    def _build_directional_candidate(self, snapshot: SpreadSnapshot, event, *, require_qualified: bool) -> dict | None:
        if event is None:
            return None
        if event.latest_spread_pct < self.threshold_pct:
            return None
        if require_qualified and event.qualified_at is None:
            return None

        if event.direction == self.POSITIVE_DIRECTION:
            display_spread_pct = snapshot.exec_long_binance_short_bybit_pct
            trade_action = self.POSITIVE_ACTION
            is_positive_direction = True
        else:
            display_spread_pct = -snapshot.exec_long_bybit_short_binance_pct
            trade_action = self.NEGATIVE_ACTION
            is_positive_direction = False

        return {
            "event": event,
            "spread_direction": event.direction,
            "trade_action": trade_action,
            "display_spread_pct": display_spread_pct,
            "display_abs_spread_pct": abs(display_spread_pct),
            "is_positive_direction": is_positive_direction,
        }

    def _build_best_overview_item(self, snapshot: SpreadSnapshot, *, require_qualified: bool) -> dict | None:
        positive_event = self._tracker.get_active_event(
            self._event_key(snapshot.canonical_symbol, self.POSITIVE_DIRECTION)
        )
        negative_event = self._tracker.get_active_event(
            self._event_key(snapshot.canonical_symbol, self.NEGATIVE_DIRECTION)
        )
        candidates = [
            candidate for candidate in (
                self._build_directional_candidate(snapshot, positive_event, require_qualified=require_qualified),
                self._build_directional_candidate(snapshot, negative_event, require_qualified=require_qualified),
            )
            if candidate is not None
        ]
        if not candidates:
            return None
        best = max(candidates, key=lambda candidate: candidate["display_abs_spread_pct"])
        return self._overview_item(snapshot, best["event"], best)

    async def get_overview(self) -> list[dict]:
        if not self._started:
            return []
        items = []
        for snapshot in self._latest_snapshots.values():
            item = self._build_best_overview_item(snapshot, require_qualified=True)
            if item is not None:
                items.append(item)
        items.sort(key=lambda item: item["display_abs_spread_pct"], reverse=True)
        return items

    def _overview_item(self, snapshot: SpreadSnapshot, event, directional: dict) -> dict:
        duration_seconds = getattr(event, "duration_seconds", 0) if event is not None else 0
        is_qualified = bool(event and event.qualified_at is not None)
        is_above_threshold = directional["display_abs_spread_pct"] >= self.threshold_pct
        return {
            "canonical_symbol": snapshot.canonical_symbol,
            "binance_symbol": snapshot.binance_symbol,
            "bybit_symbol": snapshot.bybit_symbol,
            "direction": directional["spread_direction"],
            "spread_direction": directional["spread_direction"],
            "trade_action": directional["trade_action"],
            "duration_seconds": duration_seconds,
            "raw_spread_abs": snapshot.raw_spread_abs,
            "raw_spread_pct": snapshot.raw_spread_pct,
            "exec_long_binance_short_bybit_pct": snapshot.exec_long_binance_short_bybit_pct,
            "exec_long_bybit_short_binance_pct": snapshot.exec_long_bybit_short_binance_pct,
            "display_spread_pct": directional["display_spread_pct"],
            "display_abs_spread_pct": directional["display_abs_spread_pct"],
            "is_positive_direction": directional["is_positive_direction"],
            "binance_funding": snapshot.binance_funding,
            "bybit_funding": snapshot.bybit_funding,
            "last_update_time": snapshot.timestamp.isoformat(),
            "is_qualified": is_qualified,
            "is_above_threshold": is_above_threshold,
        }

    async def get_live_overview(self, limit: int = 100) -> list[dict]:
        if not self._started:
            return []
        items = []
        for snapshot in self._latest_snapshots.values():
            item = self._build_best_overview_item(snapshot, require_qualified=False)
            if item is not None:
                items.append(item)
        items.sort(key=lambda item: item["display_abs_spread_pct"], reverse=True)
        return items[:limit]

    async def get_top_candidates(self, limit: int = 10) -> list[dict]:
        return await self.get_live_overview(limit=limit)

    @staticmethod
    def _build_history_stats(candles, events, timeframe: str) -> dict:
        closes = [candle.raw_spread_pct_close for candle in candles if candle.raw_spread_pct_close is not None]
        latest_candle = next(
            (candle for candle in candles if candle.raw_spread_pct_close is not None),
            None,
        )
        lows = [
            candle.raw_spread_pct_low
            for candle in candles
            if candle.raw_spread_pct_low is not None
        ] or closes
        highs = [
            candle.raw_spread_pct_high
            for candle in candles
            if candle.raw_spread_pct_high is not None
        ] or closes

        threshold_convergences = [
            event.convergence_seconds
            for event in events
            if event.convergence_mode == "threshold" and event.convergence_seconds is not None
        ]
        near_zero_convergences = [
            event.convergence_seconds
            for event in events
            if event.convergence_mode == "near_zero" and event.convergence_seconds is not None
        ]

        sample_count = len(closes)
        latest_value = latest_candle.raw_spread_pct_close if latest_candle is not None else None
        average_value = mean(closes) if closes else None
        z_score = None
        if sample_count >= 2 and latest_value is not None and average_value is not None:
            std_dev = pstdev(closes)
            if std_dev > 0:
                z_score = (latest_value - average_value) / std_dev

        return {
            "timeframe": timeframe,
            "sample_count": sample_count,
            "has_sufficient_history": sample_count >= 2,
            "latest_raw_spread_pct": latest_value,
            "average_raw_spread_pct": average_value,
            "period_min_raw_spread_pct": min(lows) if lows else None,
            "period_max_raw_spread_pct": max(highs) if highs else None,
            "z_score": z_score,
            "threshold_convergence_samples": len(threshold_convergences),
            "average_threshold_convergence_seconds": (
                mean(threshold_convergences) if threshold_convergences else None
            ),
            "near_zero_convergence_samples": len(near_zero_convergences),
            "average_near_zero_convergence_seconds": (
                mean(near_zero_convergences) if near_zero_convergences else None
            ),
        }

    async def _load_analytics(self, canonical_symbol: str, timeframe: str, limit: int) -> tuple[list, dict]:
        candles = await self._repository.get_candles(canonical_symbol, timeframe, limit=limit)
        events = await self._repository.get_recent_events(
            canonical_symbol,
            limit=limit,
            include_active=False,
        )
        return candles, self._build_history_stats(candles, events, timeframe)

    async def get_history(self, canonical_symbol: str, timeframe: str, limit: int = 200) -> dict:
        candles, stats = await self._load_analytics(canonical_symbol, timeframe, limit)
        return {
            "canonical_symbol": canonical_symbol,
            "timeframe": timeframe,
            "candles": [candle.to_dict() for candle in reversed(candles)],
            "stats": stats,
        }

    async def get_symbol_details(self, canonical_symbol: str, timeframe: str = "5m", limit: int = 200) -> dict:
        _, analytics = await self._load_analytics(canonical_symbol, timeframe, limit)
        trade_profile = await self._repository.get_trade_profile(canonical_symbol)
        snapshot = self._latest_snapshots.get(canonical_symbol)
        if snapshot is None:
            return {
                "canonical_symbol": canonical_symbol,
                "raw_spread_abs": None,
                "raw_spread_pct": None,
                "exec_long_binance_short_bybit_pct": None,
                "exec_long_bybit_short_binance_pct": None,
                "binance_funding": None,
                "bybit_funding": None,
                "analytics": analytics,
                "trade_profile": trade_profile.to_dict() if trade_profile else None,
            }
        payload = snapshot.to_dict()
        payload["canonical_symbol"] = canonical_symbol
        payload["analytics"] = analytics
        payload["trade_profile"] = trade_profile.to_dict() if trade_profile else None
        return payload
