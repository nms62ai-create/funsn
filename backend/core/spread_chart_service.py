"""Historical chart service for Spread Scanner."""

from datetime import datetime, timedelta, timezone
from statistics import mean, pstdev

from core.spread_metrics import (
    calculate_executable_spread_long_binance_short_bybit_pct,
    calculate_executable_spread_long_bybit_short_binance_pct,
    calculate_raw_spread,
)


SUPPORTED_CHART_RESOLUTIONS = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "1h": 3600,
}

SUPPORTED_CHART_RANGES = {
    "1h": 3600,
    "4h": 14400,
    "12h": 43200,
    "1d": 86400,
    "3d": 259200,
    "7d": 604800,
}


class SpreadChartService:
    def __init__(
        self,
        repository,
        binance_history_provider,
        bybit_history_provider,
        now_provider=None,
    ):
        self._repository = repository
        self._binance_history_provider = binance_history_provider
        self._bybit_history_provider = bybit_history_provider
        self._now_provider = now_provider or (lambda: datetime.now(timezone.utc))

    def _now(self) -> datetime:
        return self._now_provider()

    @staticmethod
    def _to_iso(value: datetime) -> str:
        return value.isoformat()

    @staticmethod
    def _resolution_step_seconds(resolution: str) -> int:
        return SUPPORTED_CHART_RESOLUTIONS.get(resolution, SUPPORTED_CHART_RESOLUTIONS["5m"])

    @staticmethod
    def _normalize_window(
        now: datetime,
        range_key: str,
        from_ts: str | None = None,
        to_ts: str | None = None,
    ) -> tuple[datetime, datetime]:
        if from_ts and to_ts:
            return datetime.fromisoformat(from_ts), datetime.fromisoformat(to_ts)
        range_seconds = SUPPORTED_CHART_RANGES.get(range_key, SUPPORTED_CHART_RANGES["1d"])
        end_ts = now
        start_ts = now - timedelta(seconds=range_seconds)
        return start_ts, end_ts

    async def _resolve_symbol_record(self, canonical_symbol: str):
        records = await self._repository.get_active_symbol_map()
        for record in records:
            if record.canonical_symbol == canonical_symbol:
                return record
        return None

    def _window_expected_buckets(
        self,
        resolution: str,
        start_ts: datetime,
        end_ts: datetime,
    ) -> int:
        step_seconds = self._resolution_step_seconds(resolution)
        total_seconds = max(0, int((end_ts - start_ts).total_seconds()))
        return max(1, (total_seconds // step_seconds) + 1)

    def _window_last_expected_bucket(
        self,
        resolution: str,
        start_ts: datetime,
        end_ts: datetime,
    ) -> datetime:
        step_seconds = self._resolution_step_seconds(resolution)
        total_seconds = max(0, int((end_ts - start_ts).total_seconds()))
        bucket_offset_seconds = (total_seconds // step_seconds) * step_seconds
        return start_ts + timedelta(seconds=bucket_offset_seconds)

    async def _ensure_exchange_window(
        self,
        exchange: str,
        symbol: str,
        resolution: str,
        start_ts: datetime,
        end_ts: datetime,
        provider,
    ) -> tuple[list, bool]:
        cached = await self._repository.get_exchange_candles(
            exchange=exchange,
            symbol=symbol,
            resolution=resolution,
            start_ts=start_ts,
            end_ts=end_ts,
        )
        coverage = await self._repository.get_exchange_candle_coverage(
            exchange=exchange,
            symbol=symbol,
            resolution=resolution,
            start_ts=start_ts,
            end_ts=end_ts,
        )
        expected_buckets = self._window_expected_buckets(resolution, start_ts, end_ts)
        last_expected_bucket = self._window_last_expected_bucket(resolution, start_ts, end_ts)
        has_full_window = (
            coverage["count"] >= expected_buckets
            and coverage["first_bucket_start_ts"] is not None
            and coverage["first_bucket_start_ts"] <= start_ts
            and coverage["last_bucket_start_ts"] is not None
            and coverage["last_bucket_start_ts"] >= last_expected_bucket
        )
        if cached and has_full_window:
            return cached, False

        fetched = await provider.fetch_candles(
            symbol=symbol,
            resolution=resolution,
            start_ts=start_ts,
            end_ts=end_ts,
        )
        if fetched:
            await self._repository.upsert_exchange_candles(fetched)
        cached = await self._repository.get_exchange_candles(
            exchange=exchange,
            symbol=symbol,
            resolution=resolution,
            start_ts=start_ts,
            end_ts=end_ts,
        )
        return cached, bool(fetched)

    def _build_bucket_grid(
        self,
        resolution: str,
        series_start_ts: datetime,
        series_end_ts: datetime,
    ) -> list[datetime]:
        step = timedelta(seconds=self._resolution_step_seconds(resolution))
        bucket_ts = series_start_ts
        buckets = []
        while bucket_ts <= series_end_ts:
            buckets.append(bucket_ts)
            bucket_ts += step
        return buckets

    @staticmethod
    def _build_stats(raw_values: list[float]) -> tuple[float | None, float, list[float], list[float], list[float], list[float], list[float]]:
        if not raw_values:
            return None, 0.0, [], [], [], [], []
        avg = mean(raw_values)
        std_dev = pstdev(raw_values) if len(raw_values) >= 2 else 0.0
        z_scores = []
        pos_1 = []
        neg_1 = []
        pos_2 = []
        neg_2 = []
        for value in raw_values:
            z_scores.append(0.0 if std_dev == 0 else (value - avg) / std_dev)
            pos_1.append(avg + std_dev)
            neg_1.append(avg - std_dev)
            pos_2.append(avg + (std_dev * 2))
            neg_2.append(avg - (std_dev * 2))
        return avg, std_dev, z_scores, pos_1, neg_1, pos_2, neg_2

    async def get_chart(
        self,
        canonical_symbol: str,
        resolution: str,
        range_key: str,
        from_ts: str | None = None,
        to_ts: str | None = None,
    ) -> dict:
        canonical_symbol = str(canonical_symbol or "").upper()
        resolution = resolution if resolution in SUPPORTED_CHART_RESOLUTIONS else "5m"
        range_key = range_key if range_key in SUPPORTED_CHART_RANGES else "1d"
        now = self._now()
        start_ts, end_ts = self._normalize_window(now, range_key, from_ts=from_ts, to_ts=to_ts)

        record = await self._resolve_symbol_record(canonical_symbol)
        if record is None:
            return {
                "canonical_symbol": canonical_symbol,
                "resolution": resolution,
                "range": range_key,
                "window": {
                    "from_ts": self._to_iso(start_ts),
                    "to_ts": self._to_iso(end_ts),
                    "source": "cache",
                },
                "live_state": {"is_live": True, "can_jump_to_now": False},
                "series": {
                    "prices": {"binance": [], "bybit": []},
                    "spread": {
                        "raw": [],
                        "exec_lb_sb": [],
                        "exec_lby_sbn": [],
                        "z_score": [],
                        "std_bands": {"pos_1": [], "neg_1": [], "pos_2": [], "neg_2": []},
                    },
                },
                "stats": {"sample_count": 0},
                "warnings": [f"Unknown symbol: {canonical_symbol}"],
            }

        binance_rows, binance_fetched = await self._ensure_exchange_window(
            "binance",
            record.binance_symbol or canonical_symbol,
            resolution,
            start_ts,
            end_ts,
            self._binance_history_provider,
        )
        bybit_rows, bybit_fetched = await self._ensure_exchange_window(
            "bybit",
            record.bybit_symbol or canonical_symbol,
            resolution,
            start_ts,
            end_ts,
            self._bybit_history_provider,
        )

        binance_by_ts = {row.bucket_start_ts: row for row in binance_rows}
        bybit_by_ts = {row.bucket_start_ts: row for row in bybit_rows}
        all_ts = sorted(set(binance_by_ts.keys()) | set(bybit_by_ts.keys()))
        series_start_ts = min(all_ts) if all_ts else start_ts
        series_end_ts = max(all_ts) if all_ts else end_ts
        bucket_grid = self._build_bucket_grid(resolution, series_start_ts, series_end_ts)

        price_binance = []
        price_bybit = []
        raw_series = []
        exec_lb_sb_series = []
        exec_lby_sbn_series = []
        raw_values = []
        gap_count = 0

        for bucket_ts in bucket_grid:
            binance_row = binance_by_ts.get(bucket_ts)
            bybit_row = bybit_by_ts.get(bucket_ts)
            timestamp = self._to_iso(bucket_ts)
            if binance_row is None or bybit_row is None:
                gap_count += 1
                price_binance.append([timestamp, binance_row.close if binance_row else None])
                price_bybit.append([timestamp, bybit_row.close if bybit_row else None])
                raw_series.append([timestamp, None])
                exec_lb_sb_series.append([timestamp, None])
                exec_lby_sbn_series.append([timestamp, None])
                continue

            raw_abs, raw_pct = calculate_raw_spread(binance_row.close, bybit_row.close)
            exec_lb_sb = calculate_executable_spread_long_binance_short_bybit_pct(
                buy_ask=binance_row.close,
                sell_bid=bybit_row.close,
            )
            exec_lby_sbn = calculate_executable_spread_long_bybit_short_binance_pct(
                buy_ask=bybit_row.close,
                sell_bid=binance_row.close,
            )
            price_binance.append([timestamp, binance_row.close])
            price_bybit.append([timestamp, bybit_row.close])
            raw_series.append([timestamp, raw_pct])
            exec_lb_sb_series.append([timestamp, exec_lb_sb])
            exec_lby_sbn_series.append([timestamp, exec_lby_sbn])
            raw_values.append(raw_pct)

        avg, std_dev, z_scores, pos_1, neg_1, pos_2, neg_2 = self._build_stats(raw_values)
        raw_valid_index = 0
        z_score_series = []
        pos_1_series = []
        neg_1_series = []
        pos_2_series = []
        neg_2_series = []
        for timestamp, raw_value in raw_series:
            if raw_value is None:
                z_score_series.append([timestamp, None])
                pos_1_series.append([timestamp, None])
                neg_1_series.append([timestamp, None])
                pos_2_series.append([timestamp, None])
                neg_2_series.append([timestamp, None])
                continue
            z_score_series.append([timestamp, z_scores[raw_valid_index]])
            pos_1_series.append([timestamp, pos_1[raw_valid_index]])
            neg_1_series.append([timestamp, neg_1[raw_valid_index]])
            pos_2_series.append([timestamp, pos_2[raw_valid_index]])
            neg_2_series.append([timestamp, neg_2[raw_valid_index]])
            raw_valid_index += 1

        source = "mixed" if (binance_fetched or bybit_fetched) else "cache"
        warnings = []
        if gap_count:
            warnings.append(f"Detected {gap_count} chart data gap(s) in selected window")
        return {
            "canonical_symbol": canonical_symbol,
            "resolution": resolution,
            "range": range_key,
            "window": {
                "from_ts": self._to_iso(start_ts),
                "to_ts": self._to_iso(end_ts),
                "source": source,
            },
            "live_state": {
                "is_live": True,
                "can_jump_to_now": False,
            },
            "series": {
                "prices": {
                    "binance": price_binance,
                    "bybit": price_bybit,
                },
                "spread": {
                    "raw": raw_series,
                    "exec_lb_sb": exec_lb_sb_series,
                    "exec_lby_sbn": exec_lby_sbn_series,
                    "z_score": z_score_series,
                    "std_bands": {
                        "pos_1": pos_1_series,
                        "neg_1": neg_1_series,
                        "pos_2": pos_2_series,
                        "neg_2": neg_2_series,
                    },
                },
            },
            "stats": {
                "sample_count": len(raw_values),
                "average_raw_spread_pct": avg,
                "std_dev_raw_spread_pct": std_dev,
                "latest_raw_spread_pct": raw_values[-1] if raw_values else None,
                "latest_exec_lb_sb_pct": (
                    exec_lb_sb_series[-1][1] if exec_lb_sb_series else None
                ),
                "latest_exec_lby_sbn_pct": (
                    exec_lby_sbn_series[-1][1] if exec_lby_sbn_series else None
                ),
                "latest_z_score": z_scores[-1] if z_scores else None,
                "period_min_raw_spread_pct": min(raw_values) if raw_values else None,
                "period_max_raw_spread_pct": max(raw_values) if raw_values else None,
            },
            "warnings": warnings,
        }
