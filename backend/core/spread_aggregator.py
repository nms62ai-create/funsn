"""Spread candle aggregation."""

from datetime import datetime, timezone

from storage.spread_models import SpreadCandle, SpreadSnapshot


class SpreadAggregator:
    def __init__(self, timeframes: tuple[str, ...] = ("1m", "5m", "15m", "1h", "4h")):
        self._timeframes = tuple(timeframes)
        self._candles: dict[tuple[str, str, datetime], SpreadCandle] = {}

    @staticmethod
    def _bucket_start(ts: datetime, timeframe: str) -> datetime:
        ts = ts.astimezone(timezone.utc).replace(second=0, microsecond=0)
        if timeframe.endswith("m"):
            minutes = int(timeframe[:-1])
            minute = (ts.minute // minutes) * minutes
            return ts.replace(minute=minute)
        hours = int(timeframe[:-1])
        hour = (ts.hour // hours) * hours
        return ts.replace(hour=hour, minute=0)

    def add_snapshot(self, snapshot: SpreadSnapshot) -> dict[str, SpreadCandle]:
        updated: dict[str, SpreadCandle] = {}
        for timeframe in self._timeframes:
            bucket_start = self._bucket_start(snapshot.timestamp, timeframe)
            key = (snapshot.canonical_symbol, timeframe, bucket_start)
            candle = self._candles.get(key)
            if candle is None:
                candle = SpreadCandle(
                    canonical_symbol=snapshot.canonical_symbol,
                    timeframe=timeframe,
                    bucket_start_ts=bucket_start,
                    raw_spread_pct_open=snapshot.raw_spread_pct,
                    raw_spread_pct_high=snapshot.raw_spread_pct,
                    raw_spread_pct_low=snapshot.raw_spread_pct,
                    raw_spread_pct_close=snapshot.raw_spread_pct,
                    exec_lb_sb_pct_close=snapshot.exec_long_binance_short_bybit_pct,
                    exec_lby_sbn_pct_close=snapshot.exec_long_bybit_short_binance_pct,
                    binance_last_close=snapshot.binance_last,
                    bybit_last_close=snapshot.bybit_last,
                    sample_count=1,
                )
                self._candles[key] = candle
            else:
                candle.raw_spread_pct_high = max(candle.raw_spread_pct_high or snapshot.raw_spread_pct, snapshot.raw_spread_pct)
                candle.raw_spread_pct_low = min(candle.raw_spread_pct_low or snapshot.raw_spread_pct, snapshot.raw_spread_pct)
                candle.raw_spread_pct_close = snapshot.raw_spread_pct
                candle.exec_lb_sb_pct_close = snapshot.exec_long_binance_short_bybit_pct
                candle.exec_lby_sbn_pct_close = snapshot.exec_long_bybit_short_binance_pct
                candle.binance_last_close = snapshot.binance_last
                candle.bybit_last_close = snapshot.bybit_last
                candle.sample_count += 1
            updated[timeframe] = candle
        return updated
