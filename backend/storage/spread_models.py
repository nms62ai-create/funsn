"""Spread scanner and spread execution storage/domain models."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional


def _iso(value: Optional[datetime]) -> Optional[str]:
    return value.isoformat() if value else None


@dataclass
class SpreadSnapshot:
    canonical_symbol: str
    timestamp: datetime
    binance_symbol: str
    bybit_symbol: str
    binance_last: float
    bybit_last: float
    binance_bid: float
    binance_ask: float
    bybit_bid: float
    bybit_ask: float
    raw_spread_abs: float
    raw_spread_pct: float
    exec_long_binance_short_bybit_pct: float
    exec_long_bybit_short_binance_pct: float
    binance_funding: Optional[float] = None
    bybit_funding: Optional[float] = None

    def to_dict(self) -> dict:
        return {
            "canonical_symbol": self.canonical_symbol,
            "timestamp": _iso(self.timestamp),
            "binance_symbol": self.binance_symbol,
            "bybit_symbol": self.bybit_symbol,
            "binance_last": self.binance_last,
            "bybit_last": self.bybit_last,
            "binance_bid": self.binance_bid,
            "binance_ask": self.binance_ask,
            "bybit_bid": self.bybit_bid,
            "bybit_ask": self.bybit_ask,
            "raw_spread_abs": self.raw_spread_abs,
            "raw_spread_pct": self.raw_spread_pct,
            "exec_long_binance_short_bybit_pct": self.exec_long_binance_short_bybit_pct,
            "exec_long_bybit_short_binance_pct": self.exec_long_bybit_short_binance_pct,
            "binance_funding": self.binance_funding,
            "bybit_funding": self.bybit_funding,
        }


@dataclass
class SpreadSignalState:
    canonical_symbol: str
    spread_type: str
    direction: str
    threshold_pct: float
    started_at: datetime
    last_seen_at: datetime
    latest_spread_pct: float
    duration_seconds: int
    qualified_at: Optional[datetime] = None
    peak_spread_pct: Optional[float] = None
    ended_at: Optional[datetime] = None
    is_active: bool = True
    convergence_mode: Optional[str] = None
    converged_at: Optional[datetime] = None
    convergence_seconds: Optional[int] = None

    def to_dict(self) -> dict:
        return {
            "canonical_symbol": self.canonical_symbol,
            "spread_type": self.spread_type,
            "direction": self.direction,
            "threshold_pct": self.threshold_pct,
            "started_at": _iso(self.started_at),
            "qualified_at": _iso(self.qualified_at),
            "last_seen_at": _iso(self.last_seen_at),
            "ended_at": _iso(self.ended_at),
            "latest_spread_pct": self.latest_spread_pct,
            "peak_spread_pct": self.peak_spread_pct,
            "duration_seconds": self.duration_seconds,
            "is_active": self.is_active,
            "convergence_mode": self.convergence_mode,
            "converged_at": _iso(self.converged_at),
            "convergence_seconds": self.convergence_seconds,
        }


@dataclass
class SpreadTradeProfile:
    canonical_symbol: str
    preferred_direction: str
    notional_usdt: float
    open_threshold_pct: float
    close_threshold_pct: float
    max_hold_minutes: int
    execution_status: str

    def to_dict(self) -> dict:
        return {
            "canonical_symbol": self.canonical_symbol,
            "preferred_direction": self.preferred_direction,
            "notional_usdt": self.notional_usdt,
            "open_threshold_pct": self.open_threshold_pct,
            "close_threshold_pct": self.close_threshold_pct,
            "max_hold_minutes": self.max_hold_minutes,
            "execution_status": self.execution_status,
        }


@dataclass
class SpreadCandle:
    canonical_symbol: str
    timeframe: str
    bucket_start_ts: datetime
    raw_spread_pct_open: Optional[float] = None
    raw_spread_pct_high: Optional[float] = None
    raw_spread_pct_low: Optional[float] = None
    raw_spread_pct_close: Optional[float] = None
    exec_lb_sb_pct_close: Optional[float] = None
    exec_lby_sbn_pct_close: Optional[float] = None
    binance_last_close: Optional[float] = None
    bybit_last_close: Optional[float] = None
    sample_count: int = 0

    def to_dict(self) -> dict:
        return {
            "canonical_symbol": self.canonical_symbol,
            "timeframe": self.timeframe,
            "bucket_start_ts": _iso(self.bucket_start_ts),
            "raw_spread_pct_open": self.raw_spread_pct_open,
            "raw_spread_pct_high": self.raw_spread_pct_high,
            "raw_spread_pct_low": self.raw_spread_pct_low,
            "raw_spread_pct_close": self.raw_spread_pct_close,
            "exec_lb_sb_pct_close": self.exec_lb_sb_pct_close,
            "exec_lby_sbn_pct_close": self.exec_lby_sbn_pct_close,
            "binance_last_close": self.binance_last_close,
            "bybit_last_close": self.bybit_last_close,
            "sample_count": self.sample_count,
        }


@dataclass
class SpreadExchangeCandle:
    exchange: str
    symbol: str
    resolution: str
    bucket_start_ts: datetime
    open: float
    high: float
    low: float
    close: float
    volume: Optional[float] = None
    fetched_at: Optional[datetime] = None

    def to_dict(self) -> dict:
        return {
            "exchange": self.exchange,
            "symbol": self.symbol,
            "resolution": self.resolution,
            "bucket_start_ts": _iso(self.bucket_start_ts),
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
            "fetched_at": _iso(self.fetched_at),
        }


@dataclass
class SpreadPositionLeg:
    position_id: str
    leg_role: str
    exchange: str
    symbol: str
    side: str
    leverage: int
    target_quantity: float
    entry_limit_price: Optional[float] = None
    entry_order_id: Optional[str] = None
    entry_filled_quantity: float = 0.0
    entry_average_price: Optional[float] = None
    close_order_id: Optional[str] = None
    close_filled_quantity: float = 0.0
    close_average_price: Optional[float] = None
    realized_pnl: float = 0.0
    total_fees: float = 0.0
    status: str = "PENDING"

    def to_dict(self) -> dict:
        return {
            "position_id": self.position_id,
            "leg_role": self.leg_role,
            "exchange": self.exchange,
            "symbol": self.symbol,
            "side": self.side,
            "leverage": self.leverage,
            "target_quantity": self.target_quantity,
            "entry_limit_price": self.entry_limit_price,
            "entry_order_id": self.entry_order_id,
            "entry_filled_quantity": self.entry_filled_quantity,
            "entry_average_price": self.entry_average_price,
            "close_order_id": self.close_order_id,
            "close_filled_quantity": self.close_filled_quantity,
            "close_average_price": self.close_average_price,
            "realized_pnl": self.realized_pnl,
            "total_fees": self.total_fees,
            "status": self.status,
        }


@dataclass
class SpreadPosition:
    id: str
    canonical_symbol: str
    direction: str
    status: str
    opened_at: datetime
    closed_at: Optional[datetime] = None
    entry_notional_usdt: float = 0.0
    entry_spread_pct: Optional[float] = None
    realized_pnl: float = 0.0
    total_fees: float = 0.0
    net_pnl: float = 0.0
    gross_unrealized_pnl: float = 0.0
    legs: list[SpreadPositionLeg] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "canonical_symbol": self.canonical_symbol,
            "direction": self.direction,
            "status": self.status,
            "opened_at": _iso(self.opened_at),
            "closed_at": _iso(self.closed_at),
            "entry_notional_usdt": self.entry_notional_usdt,
            "entry_spread_pct": self.entry_spread_pct,
            "realized_pnl": self.realized_pnl,
            "total_fees": self.total_fees,
            "net_pnl": self.net_pnl,
            "gross_unrealized_pnl": self.gross_unrealized_pnl,
            "legs": [leg.to_dict() for leg in self.legs],
        }
