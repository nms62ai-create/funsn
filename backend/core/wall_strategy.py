"""Pure helpers for the Bybit lower-wall long strategy."""

from dataclasses import dataclass
from typing import Optional

from storage.models import OrderBookDepthSnapshot


@dataclass
class WallStrategyConfig:
    baseline_band_pct: float = 1.0
    min_bid_multiplier: float = 2.5
    max_depth_age_ms: int = 250


@dataclass
class WallBaseline:
    total_bid_size: float = 0.0
    level_count: int = 0
    sample_count: int = 0
    total_ask_size: float = 0.0
    ask_level_count: int = 0

    @property
    def average_bid_level_size(self) -> float:
        if self.level_count <= 0:
            return 0.0
        return self.total_bid_size / self.level_count

    @property
    def average_ask_level_size(self) -> float:
        if self.ask_level_count <= 0:
            return 0.0
        return self.total_ask_size / self.ask_level_count


@dataclass
class WallEntrySignal:
    should_enter: bool
    reason: str
    lower_wall_price: Optional[float] = None
    lower_wall_size: float = 0.0
    multiplier: float = 0.0
    stop_price: Optional[float] = None


@dataclass
class WallExitSignal:
    should_exit: bool
    reason: str = ""


@dataclass
class WallTakeProfitSignal:
    should_place: bool
    reason: str
    upper_wall_price: Optional[float] = None
    upper_wall_size: float = 0.0
    multiplier: float = 0.0
    take_profit_price: Optional[float] = None


@dataclass
class WallPosition:
    lower_wall_price: float
    baseline_size: float
    entry_price: float
    stop_price: float


class BybitWallDetector:
    """Detects normalized lower bid walls from depth snapshots."""

    def __init__(self, config: WallStrategyConfig):
        self.config = config
        self.baseline = WallBaseline()

    def add_baseline_snapshot(self, snapshot: OrderBookDepthSnapshot) -> None:
        bid_levels = self._bid_levels_in_band(snapshot)
        ask_levels = self._ask_levels_in_band(snapshot)
        if not bid_levels and not ask_levels:
            return
        if bid_levels:
            self.baseline.total_bid_size += sum(qty for _, qty in bid_levels)
            self.baseline.level_count += len(bid_levels)
        if ask_levels:
            self.baseline.total_ask_size += sum(qty for _, qty in ask_levels)
            self.baseline.ask_level_count += len(ask_levels)
        self.baseline.sample_count += 1

    def detect_entry(
        self,
        snapshot: OrderBookDepthSnapshot,
        *,
        now_ms: int,
        entry_price: float,
        funding_rate: float,
        tick_size: float,
    ) -> WallEntrySignal:
        if self._is_stale(snapshot, now_ms):
            return WallEntrySignal(False, "stale_depth")
        baseline_size = self.baseline.average_bid_level_size
        if baseline_size <= 0:
            return WallEntrySignal(False, "no_baseline")

        levels = self._bid_levels_in_band(snapshot)
        if not levels:
            return WallEntrySignal(False, "no_bid_levels")

        wall_price, wall_size = max(levels, key=lambda item: item[1])
        multiplier = wall_size / baseline_size if baseline_size > 0 else 0.0
        if multiplier < self.config.min_bid_multiplier:
            return WallEntrySignal(
                False,
                "wall_too_small",
                lower_wall_price=wall_price,
                lower_wall_size=wall_size,
                multiplier=multiplier,
            )

        stop_price = self._stop_price(
            entry_price=entry_price,
            wall_price=wall_price,
            funding_rate=funding_rate,
            tick_size=tick_size,
        )
        if stop_price is None:
            return WallEntrySignal(
                False,
                "stop_not_behind_wall",
                lower_wall_price=wall_price,
                lower_wall_size=wall_size,
                multiplier=multiplier,
            )

        return WallEntrySignal(
            True,
            "lower_wall",
            lower_wall_price=wall_price,
            lower_wall_size=wall_size,
            multiplier=multiplier,
            stop_price=stop_price,
        )

    def detect_exit(
        self,
        snapshot: OrderBookDepthSnapshot,
        *,
        position: WallPosition,
        flow_danger_reason: Optional[str] = None,
    ) -> WallExitSignal:
        if flow_danger_reason:
            return WallExitSignal(True, flow_danger_reason)

        required_size = position.baseline_size * self.config.min_bid_multiplier
        wall_size = 0.0
        for price, qty in snapshot.bids:
            if price == position.lower_wall_price:
                wall_size = qty
                break
        if wall_size < required_size:
            return WallExitSignal(True, "lower_wall_gone")
        return WallExitSignal(False)

    def detect_take_profit(
        self,
        snapshot: OrderBookDepthSnapshot,
        *,
        now_ms: int,
        entry_price: float,
        tick_size: float,
    ) -> WallTakeProfitSignal:
        if self._is_stale(snapshot, now_ms):
            return WallTakeProfitSignal(False, "stale_depth")
        baseline_size = self.baseline.average_ask_level_size or self.baseline.average_bid_level_size
        if baseline_size <= 0:
            return WallTakeProfitSignal(False, "no_baseline")
        if entry_price <= 0 or tick_size <= 0:
            return WallTakeProfitSignal(False, "invalid_price")

        levels = [
            (price, qty)
            for price, qty in self._ask_levels_in_band(snapshot)
            if price > entry_price and qty > 0
        ]
        if not levels:
            return WallTakeProfitSignal(False, "no_ask_levels")

        required_size = baseline_size * self.config.min_bid_multiplier
        qualifying = [(price, qty) for price, qty in levels if qty >= required_size]
        if not qualifying:
            wall_price, wall_size = max(levels, key=lambda item: item[1])
            return WallTakeProfitSignal(
                False,
                "upper_wall_too_small",
                upper_wall_price=wall_price,
                upper_wall_size=wall_size,
                multiplier=wall_size / baseline_size,
            )

        wall_price, wall_size = min(qualifying, key=lambda item: item[0])
        take_profit_price = round(wall_price - tick_size, 10)
        if take_profit_price <= entry_price:
            return WallTakeProfitSignal(
                False,
                "take_profit_not_above_entry",
                upper_wall_price=wall_price,
                upper_wall_size=wall_size,
                multiplier=wall_size / baseline_size,
                take_profit_price=take_profit_price,
            )
        return WallTakeProfitSignal(
            True,
            "upper_wall",
            upper_wall_price=wall_price,
            upper_wall_size=wall_size,
            multiplier=wall_size / baseline_size,
            take_profit_price=take_profit_price,
        )

    def _bid_levels_in_band(
        self,
        snapshot: OrderBookDepthSnapshot,
    ) -> list[tuple[float, float]]:
        mid = snapshot.mid_price
        if mid <= 0:
            return []
        lower_bound = mid * (1.0 - (self.config.baseline_band_pct / 100.0))
        return [
            (price, qty)
            for price, qty in snapshot.bids
            if lower_bound <= price <= mid and qty > 0
        ]

    def _ask_levels_in_band(
        self,
        snapshot: OrderBookDepthSnapshot,
    ) -> list[tuple[float, float]]:
        mid = snapshot.mid_price
        if mid <= 0:
            return []
        upper_bound = mid * (1.0 + (self.config.baseline_band_pct / 100.0))
        return [
            (price, qty)
            for price, qty in snapshot.asks
            if mid <= price <= upper_bound and qty > 0
        ]

    def _is_stale(self, snapshot: OrderBookDepthSnapshot, now_ms: int) -> bool:
        return bool(snapshot.timestamp and now_ms - snapshot.timestamp > self.config.max_depth_age_ms)

    @staticmethod
    def _stop_price(
        *,
        entry_price: float,
        wall_price: float,
        funding_rate: float,
        tick_size: float,
    ) -> Optional[float]:
        if entry_price <= 0 or wall_price <= 0 or funding_rate <= 0 or tick_size <= 0:
            return None
        behind_wall = wall_price - tick_size
        max_loss_stop = entry_price * (1.0 - funding_rate)
        stop_price = max(behind_wall, max_loss_stop)
        if stop_price >= wall_price:
            return None
        return round(stop_price, 10)
