"""Historical analysis helpers for the Binance Liquidity Catch strategy."""

import inspect
import logging
import math
from datetime import datetime, time, timedelta, timezone
from typing import Optional

import aiohttp

from storage.database import Database
from storage.models import FundingEventObservation

logger = logging.getLogger("lc_analyzer")


class FundingEventAnalyzer:
    """Analyzes recent funding observations to estimate flush and rebound behavior."""

    def __init__(self, db: Database):
        self.db = db
        self.session = aiohttp.ClientSession()

    async def close(self):
        if self.session and not self.session.closed:
            await self.session.close()

    async def get_klines(
        self,
        symbol: str,
        interval: str,
        start_time: int,
        end_time: int,
        limit: int = 1500,
    ) -> list:
        """Fetch klines from Binance API."""
        url = "https://fapi.binance.com/fapi/v1/klines"
        params = {
            "symbol": symbol,
            "interval": interval,
            "startTime": start_time,
            "endTime": end_time,
            "limit": limit,
        }
        try:
            async with self.session.get(url, params=params) as resp:
                if resp.status == 200:
                    return await resp.json()
                text = await resp.text()
                logger.error("Failed to fetch klines: %s - %s", resp.status, text)
                return []
        except Exception as exc:
            logger.error("Exception fetching klines: %s", exc)
            return []

    async def analyze_past_events(
        self,
        symbol: str,
        current_funding_rate: float,
        current_t0: datetime,
    ) -> dict:
        """Aggregate same-symbol or fallback all-symbol observations from yesterday and today."""
        target_symbol = str(symbol or "").upper()
        current_t0 = self._ensure_utc(current_t0)
        window_start, window_end = self._analysis_window(current_t0)

        symbol_rows = await self._get_symbol_observations(target_symbol, window_start, window_end)
        valid_symbol_rows = self._filter_valid(symbol_rows)
        if len(valid_symbol_rows) < 3:
            symbol_rows = await self._hydrate_missing_symbol_observations(
                target_symbol,
                symbol_rows,
                current_t0,
            )
            valid_symbol_rows = self._filter_valid(symbol_rows)

        all_rows = await self._get_recent_observations(window_start, window_end)
        combined = self._merge_observations(all_rows, symbol_rows)

        valid_all_rows = self._filter_valid(combined)

        if len(valid_symbol_rows) >= 3:
            selected = valid_symbol_rows
            history_source = "symbol"
        else:
            selected = valid_all_rows
            history_source = "all"

        if not selected:
            return {
                "event_count": 0,
                "selected_event_count": 0,
                "same_symbol_event_count": len(valid_symbol_rows),
                "total_valid_event_count": len(valid_all_rows),
                "confidence": "none",
                "history_source": history_source if valid_all_rows else "symbol",
                "median_drop_multiple": 0.8,
                "p70_drop_multiple": 0.8,
                "median_rebound_ratio": 0.5,
                "p70_rebound_ratio": 0.5,
                "events_analyzed": len(valid_all_rows),
                "current_funding_rate": abs(float(current_funding_rate or 0.0)),
            }

        drop_multiples = sorted(self._drop_multiple(row) for row in selected)
        rebound_ratios = sorted(self._rebound_ratio(row) for row in selected)

        confidence = "none"
        if history_source == "symbol" and len(valid_symbol_rows) >= 3:
            confidence = "high"
        elif selected:
            confidence = "medium"

        return {
            "event_count": len(selected),
            "selected_event_count": len(selected),
            "same_symbol_event_count": len(valid_symbol_rows),
            "total_valid_event_count": len(valid_all_rows),
            "confidence": confidence,
            "history_source": history_source,
            "median_drop_multiple": self._median(drop_multiples),
            "p70_drop_multiple": self._percentile_nearest_rank(drop_multiples, 0.70),
            "median_rebound_ratio": self._median(rebound_ratios, default=0.5),
            "p70_rebound_ratio": self._percentile_nearest_rank(rebound_ratios, 0.70, default=0.5),
            "events_analyzed": len(valid_all_rows),
            "current_funding_rate": abs(float(current_funding_rate or 0.0)),
        }

    async def _get_symbol_observations(
        self,
        symbol: str,
        window_start: datetime,
        window_end: datetime,
    ) -> list[FundingEventObservation]:
        rows = await self.db.get_observations_for_symbol(symbol, limit=200)
        return [
            row for row in rows
            if row.t0_time and window_start <= self._ensure_utc(row.t0_time) <= window_end
        ]

    async def _get_recent_observations(
        self,
        window_start: datetime,
        window_end: datetime,
    ) -> list[FundingEventObservation]:
        getter = getattr(self.db, "get_recent_observations", None)
        if callable(getter):
            return await getter(window_start, window_end, limit=200)
        return []

    async def _hydrate_missing_symbol_observations(
        self,
        symbol: str,
        existing_rows: list[FundingEventObservation],
        current_t0: datetime,
    ) -> list[FundingEventObservation]:
        observations = list(existing_rows)
        existing_keys = {
            self._observation_key(row)
            for row in observations
            if row.t0_time is not None
        }

        for event_t0 in self._recent_funding_times(current_t0):
            key = ("binance", symbol, event_t0.isoformat())
            if key in existing_keys:
                continue
            try:
                maybe_obs = self._fetch_and_create_observation(symbol, event_t0)
                new_obs = await maybe_obs if inspect.isawaitable(maybe_obs) else maybe_obs
            except Exception as exc:
                logger.warning("Failed to fetch historical observation for %s @ %s: %s", symbol, event_t0, exc)
                new_obs = None
            if new_obs is None:
                continue
            try:
                await self.db.save_observation(new_obs)
            except Exception as exc:
                logger.warning("Failed to save historical observation for %s @ %s: %s", symbol, event_t0, exc)
            observations.append(new_obs)
            existing_keys.add(self._observation_key(new_obs))

        return observations

    @staticmethod
    def _analysis_window(current_t0: datetime) -> tuple[datetime, datetime]:
        start = datetime.combine(
            (current_t0 - timedelta(days=7)).date(),
            time.min,
            tzinfo=timezone.utc,
        )
        end = current_t0
        return start, end

    @staticmethod
    def _recent_funding_times(current_t0: datetime) -> list[datetime]:
        slots = []
        t = current_t0 - timedelta(hours=8)
        for _ in range(6):
            slots.append(t)
            t -= timedelta(hours=8)
        return slots

    @staticmethod
    def _ensure_utc(value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    @staticmethod
    def _observation_key(row: FundingEventObservation) -> tuple[str, str, str]:
        exchange = str(row.exchange or "binance").lower()
        symbol = str(row.symbol or "").upper()
        t0 = FundingEventAnalyzer._ensure_utc(row.t0_time).isoformat()
        return exchange, symbol, t0

    def _merge_observations(
        self,
        left: list[FundingEventObservation],
        right: list[FundingEventObservation],
    ) -> list[FundingEventObservation]:
        merged: dict[tuple[str, str, str], FundingEventObservation] = {}
        for row in left + right:
            if not row.t0_time:
                continue
            merged[self._observation_key(row)] = row
        return sorted(
            merged.values(),
            key=lambda row: self._ensure_utc(row.t0_time),
            reverse=True,
        )

    @staticmethod
    def _filter_valid(rows: list[FundingEventObservation]) -> list[FundingEventObservation]:
        result = []
        for row in rows:
            if not row.t0_time:
                continue
            if float(row.funding_rate or 0.0) >= -0.001:
                continue
            if not row.reference_price or row.reference_price <= 0:
                continue
            if not row.low_5s or row.low_5s <= 0:
                continue
            if FundingEventAnalyzer._drop_multiple(row) <= 0:
                continue
            result.append(row)
        return result

    @staticmethod
    def _drop_multiple(row: FundingEventObservation) -> float:
        if row.drop_5s_multiple and row.drop_5s_multiple > 0:
            return float(row.drop_5s_multiple)
        reference_price = float(row.reference_price or 0.0)
        low_5s = float(row.low_5s or 0.0)
        funding_rate = abs(float(row.funding_rate or 0.0))
        if reference_price <= 0 or low_5s <= 0 or funding_rate <= 0:
            return 0.0
        drop_pct = (reference_price - low_5s) / reference_price
        return drop_pct / funding_rate if drop_pct > 0 else 0.0

    @staticmethod
    def _rebound_ratio(row: FundingEventObservation) -> float:
        low_5s = float(row.low_5s or 0.0)
        rebound_high = float(row.rebound_5s_high or 0.0)
        reference_price = float(row.reference_price or 0.0)
        if low_5s > 0 and rebound_high > low_5s and reference_price > low_5s:
            drop_distance = reference_price - low_5s
            rebound_distance = rebound_high - low_5s
            if drop_distance > 0 and rebound_distance > 0:
                return rebound_distance / drop_distance
        if row.rebound_5s_ratio and row.rebound_5s_ratio > 0:
            return float(row.rebound_5s_ratio)
        return 0.5

    @staticmethod
    def _median(values: list[float], default: float = 0.8) -> float:
        if not values:
            return default
        mid = len(values) // 2
        if len(values) % 2:
            return float(values[mid])
        return float((values[mid - 1] + values[mid]) / 2)

    @staticmethod
    def _percentile_nearest_rank(values: list[float], percentile: float, default: float = 0.8) -> float:
        if not values:
            return default
        rank = max(1, math.ceil(len(values) * percentile))
        return float(values[rank - 1])

    async def _fetch_and_create_observation(
        self,
        symbol: str,
        t0: datetime,
    ) -> Optional[FundingEventObservation]:
        """Best-effort builder for missing historical observations."""
        t0_ts = int(t0.timestamp() * 1000)
        klines = await self.get_klines(
            symbol,
            "1m",
            t0_ts - (5 * 60 * 1000),
            t0_ts + (5 * 60 * 1000),
        )
        if not klines:
            return None

        ref_kline = None
        for kline in klines:
            if int(kline[0]) < t0_ts <= int(kline[6]):
                ref_kline = kline
                break
        if ref_kline is None:
            for kline in reversed(klines):
                if int(kline[6]) < t0_ts:
                    ref_kline = kline
                    break
        if ref_kline is None:
            return None

        historical_funding = await self._fetch_historical_funding(symbol, t0_ts)
        if historical_funding is None:
            return None

        reference_price = float(ref_kline[4])
        low_5s = reference_price
        rebound_5s_high = reference_price
        for kline in klines:
            k_start = int(kline[0])
            if k_start < t0_ts:
                continue
            if (k_start - t0_ts) > 5000:
                continue
            low_5s = min(low_5s, float(kline[3]))
            rebound_5s_high = max(rebound_5s_high, float(kline[2]))

        drop_pct = (reference_price - low_5s) / reference_price if reference_price else 0.0
        rebound_pct = (rebound_5s_high - low_5s) / low_5s if low_5s else 0.0
        rebound_ratio = (
            (rebound_5s_high - low_5s) / (reference_price - low_5s)
            if reference_price > low_5s
            else None
        )

        return FundingEventObservation(
            exchange="binance",
            symbol=str(symbol).upper(),
            t0_time=self._ensure_utc(t0),
            funding_rate=float(historical_funding),
            reference_price=reference_price,
            low_5s=low_5s,
            drop_5s_pct=drop_pct or None,
            drop_5s_multiple=(drop_pct / abs(historical_funding)) if historical_funding and drop_pct > 0 else None,
            rebound_5s_high=rebound_5s_high,
            rebound_5s_pct=rebound_pct or None,
            rebound_5s_ratio=rebound_ratio,
            created_at=datetime.now(timezone.utc),
        )

    async def _fetch_historical_funding(self, symbol: str, t0_ms: int) -> Optional[float]:
        url = "https://fapi.binance.com/fapi/v1/fundingRate"
        params = {
            "symbol": symbol,
            "startTime": t0_ms - 1000,
            "endTime": t0_ms + 1000,
            "limit": 1,
        }
        try:
            async with self.session.get(url, params=params) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()
                if data:
                    return float(data[0]["fundingRate"])
                return None
        except Exception:
            return None
