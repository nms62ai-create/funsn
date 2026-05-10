"""Data models for the application."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Optional


def format_instrument_label(exchange: str, symbol: str) -> str:
    """Format instrument context for logs and status updates."""
    ex = str(exchange or "").strip().lower()
    sym = str(symbol or "").strip().upper()
    if ex and sym:
        return f"{ex}:{sym}"
    return ex or sym


class TradeStatus(str, Enum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    PARTIAL = "PARTIAL"
    CANCELED = "CANCELED"
    NO_TRADE = "NO_TRADE"


class TaskState(str, Enum):
    IDLE = "IDLE"
    MONITORING = "MONITORING"
    WARMUP = "WARMUP"
    EXECUTING = "EXECUTING"
    ARMED = "ARMED"
    TRIGGERED = "TRIGGERED"    # T0 reached
    WAITING_FILL = "WAITING_FILL"
    PENDING_ENTRY = "PENDING_ENTRY"
    IN_POSITION = "IN_POSITION"
    PENDING_EXIT = "PENDING_EXIT"
    CLOSING = "CLOSING"
    DONE = "DONE"
    ERROR = "ERROR"
    # New States for Liquidity Catch
    ANALYZING = "ANALYZING"
    HEATMAP = "HEATMAP"
    LADDER_PLACED = "LADDER_PLACED"
    BLACKOUT = "BLACKOUT"
    MANAGING = "MANAGING"
    RECONCILING = "RECONCILING"


class EntryStrategy(str, Enum):
    MID_SPREAD = "A"        # aggressive dynamic offset from best_bid
    BEST_ASK = "B"          # best_ask
    ASK_MINUS_TICK = "C"    # best_ask - 1 tick
    BEST_BID = "D"          # legacy exact best_bid
    LIQUIDITY_CATCH = "L"   # buy-ladder before T0
    LIQUIDITY_CATCH_SIMPLE = "L1"  # simplified buy-ladder before T0
    BYBIT_WALL_LONG = "W"   # Bybit post-funding lower-wall long


class OrderSide(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


@dataclass
class FundingRate:
    """Funding rate data from an exchange."""
    symbol: str
    exchange: str
    rate: float
    next_funding_time: int  # Unix timestamp ms
    mark_price: float
    timestamp: int = 0

    def to_dict(self) -> dict:
        return {
            "symbol": self.symbol,
            "exchange": self.exchange,
            "rate": self.rate,
            "next_funding_time": self.next_funding_time,
            "mark_price": self.mark_price,
            "timestamp": self.timestamp,
        }


@dataclass
class OrderBookSnapshot:
    """Top-of-book snapshot."""
    best_bid: float
    best_bid_qty: float
    best_ask: float
    best_ask_qty: float
    timestamp: int = 0

    @property
    def mid_price(self) -> float:
        return (self.best_bid + self.best_ask) / 2

    @property
    def spread(self) -> float:
        return self.best_ask - self.best_bid


@dataclass
class OrderBookDepthSnapshot:
    """Multi-level orderbook snapshot."""
    symbol: str
    bids: list[tuple[float, float]]
    asks: list[tuple[float, float]]
    timestamp: int = 0
    depth: int = 50

    @property
    def best_bid(self) -> float:
        return self.bids[0][0] if self.bids else 0.0

    @property
    def best_bid_qty(self) -> float:
        return self.bids[0][1] if self.bids else 0.0

    @property
    def best_ask(self) -> float:
        return self.asks[0][0] if self.asks else 0.0

    @property
    def best_ask_qty(self) -> float:
        return self.asks[0][1] if self.asks else 0.0

    @property
    def mid_price(self) -> float:
        if not self.best_bid or not self.best_ask:
            return 0.0
        return (self.best_bid + self.best_ask) / 2

    @property
    def spread(self) -> float:
        if not self.best_bid or not self.best_ask:
            return 0.0
        return self.best_ask - self.best_bid


@dataclass
class OrderResult:
    """Result of an order operation."""
    order_id: str
    status: str             # NEW, FILLED, PARTIALLY_FILLED, CANCELED
    filled_price: Optional[float] = None
    filled_qty: Optional[float] = None
    timestamp: int = 0
    client_order_id: Optional[str] = None
    exchange_update_time: Optional[int] = None
    transact_time: Optional[int] = None

    def to_dict(self) -> dict:
        return {
            "order_id": self.order_id,
            "status": self.status,
            "filled_price": self.filled_price,
            "filled_qty": self.filled_qty,
            "timestamp": self.timestamp,
            "client_order_id": self.client_order_id,
            "exchange_update_time": self.exchange_update_time,
            "transact_time": self.transact_time,
        }


@dataclass
class TradeTask:
    """User-defined trading task configuration."""
    id: str                        # UUID
    exchange: str                  # "binance"
    symbol: str                    # "ETHUSDT"
    t0_time: datetime              # Target time (UTC)
    quantity: float                # Volume in coins
    funding_rate: float            # e.g. 0.005 for 0.5%
    strategy: EntryStrategy        # A/B/C/D
    leverage: int                  # e.g. 10
    ff_pct: float = 0.0            # Entry slippage floor, e.g. 0.01 for 1.0%
    notional_usdt: Optional[float] = None  # Original USDT budget, if entered by value
    state: TaskState = TaskState.IDLE
    tick_size: float = 0.01        # Price tick size for the instrument
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    # W strategy specific
    wall_baseline_seconds: float = 20.0
    wall_entry_window_ms: int = 250
    wall_danger_window_seconds: float = 2.0
    wall_position_timeout_seconds: float = 15.0
    wall_baseline_band_pct: float = 1.0
    wall_min_bid_multiplier: float = 2.5
    wall_ioc_offset_pct: float = 0.03
    wall_min_drop_pct: float = 0.0
    wall_sdk_mode: str = "log_only"

    @property
    def instrument_label(self) -> str:
        return format_instrument_label(self.exchange, self.symbol)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "exchange": self.exchange,
            "symbol": self.symbol,
            "instrument": self.instrument_label,
            "t0_time": self.t0_time.isoformat(),
            "quantity": self.quantity,
            "funding_rate": self.funding_rate,
            "ff_pct": self.ff_pct,
            "notional_usdt": self.notional_usdt,
            "strategy": self.strategy.value,
            "leverage": self.leverage,
            "state": self.state.value,
            "tick_size": self.tick_size,
            "created_at": self.created_at.isoformat(),
            # LC specific
            "lc_ladder_count": getattr(self, "lc_ladder_count", 3),
            "lc_ladder_weights": getattr(self, "lc_ladder_weights", [0.2, 0.3, 0.5]),
            "lc_placement_offset_ms": max(0, int(getattr(self, "lc_placement_offset_ms", 100) or 0)),
            "lc_stop_loss_pct": getattr(self, "lc_stop_loss_pct", 0.02),
            "lc_take_profit_factor": getattr(self, "lc_take_profit_factor", 0.8),
            "lc_profit_activation": getattr(self, "lc_profit_activation", 0.5),
            "lc_profit_lock": getattr(self, "lc_profit_lock", 0.5),
            "lc_zone_width_pct": getattr(self, "lc_zone_width_pct", 0.5),
            "lc_blackout_s": getattr(self, "lc_blackout_s", 3.0),
            "lc_test_mode": getattr(self, "lc_test_mode", False),
            "lc_history_source": getattr(self, "lc_history_source", "symbol"),
            # W specific
            "wall_baseline_seconds": getattr(self, "wall_baseline_seconds", 20.0),
            "wall_entry_window_ms": getattr(self, "wall_entry_window_ms", 250),
            "wall_danger_window_seconds": getattr(self, "wall_danger_window_seconds", 2.0),
            "wall_position_timeout_seconds": getattr(self, "wall_position_timeout_seconds", 15.0),
            "wall_baseline_band_pct": getattr(self, "wall_baseline_band_pct", 1.0),
            "wall_min_bid_multiplier": getattr(self, "wall_min_bid_multiplier", 2.5),
            "wall_ioc_offset_pct": getattr(self, "wall_ioc_offset_pct", 0.03),
            "wall_min_drop_pct": getattr(self, "wall_min_drop_pct", 0.0),
            "wall_sdk_mode": getattr(self, "wall_sdk_mode", "log_only"),
        }


@dataclass
class TradeRecord:
    """Persisted trade result from the database."""
    id: Optional[int] = None
    exchange: str = ""
    symbol: str = ""
    side: str = "SELL"
    entry_price: Optional[float] = None
    close_price: Optional[float] = None
    quantity: float = 0.0
    funding_rate: float = 0.0
    strategy: str = "A"
    leverage: int = 1
    status: str = "FAILED"
    pnl: Optional[float] = None
    fee: Optional[float] = None
    funding_paid: Optional[float] = None
    note: Optional[str] = None
    t0_time: Optional[str] = None
    executed_at: Optional[str] = None
    duration_ms: Optional[int] = None
    created_at: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "exchange": self.exchange,
            "symbol": self.symbol,
            "side": self.side,
            "entry_price": self.entry_price,
            "close_price": self.close_price,
            "quantity": self.quantity,
            "funding_rate": self.funding_rate,
            "strategy": self.strategy,
            "leverage": self.leverage,
            "status": self.status,
            "pnl": self.pnl,
            "fee": self.fee,
            "funding_paid": self.funding_paid,
            "note": self.note,
            "t0_time": self.t0_time,
            "executed_at": self.executed_at,
            "duration_ms": self.duration_ms,
            "created_at": self.created_at,
        }


@dataclass
class LogEntry:
    """Log entry for display and storage."""
    id: Optional[int] = None
    trade_id: Optional[int] = None
    level: str = "INFO"
    message: str = ""
    timestamp: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "trade_id": self.trade_id,
            "level": self.level,
            "message": self.message,
            "timestamp": self.timestamp,
        }


@dataclass
class FundingEventObservation:
    """Historical observation of a funding event's price action."""
    id: Optional[int] = None
    exchange: str = "binance"
    symbol: str = ""
    t0_time: Optional[datetime] = None
    funding_rate: float = 0.0
    reference_price: Optional[float] = None
    low_5s: Optional[float] = None
    low_15s: Optional[float] = None
    low_30s: Optional[float] = None
    low_60s: Optional[float] = None
    low_5s_ms: Optional[int] = None
    low_15s_ms: Optional[int] = None
    low_30s_ms: Optional[int] = None
    low_60s_ms: Optional[int] = None
    drop_5s_pct: Optional[float] = None
    drop_15s_pct: Optional[float] = None
    drop_30s_pct: Optional[float] = None
    drop_60s_pct: Optional[float] = None
    drop_5s_multiple: Optional[float] = None
    drop_15s_multiple: Optional[float] = None
    drop_30s_multiple: Optional[float] = None
    drop_60s_multiple: Optional[float] = None
    rebound_5s_high: Optional[float] = None
    rebound_15s_high: Optional[float] = None
    rebound_30s_high: Optional[float] = None
    rebound_60s_high: Optional[float] = None
    rebound_5s_ms: Optional[int] = None
    rebound_15s_ms: Optional[int] = None
    rebound_30s_ms: Optional[int] = None
    rebound_60s_ms: Optional[int] = None
    rebound_5s_pct: Optional[float] = None
    rebound_15s_pct: Optional[float] = None
    rebound_30s_pct: Optional[float] = None
    rebound_60s_pct: Optional[float] = None
    rebound_5s_ratio: Optional[float] = None
    rebound_15s_ratio: Optional[float] = None
    rebound_30s_ratio: Optional[float] = None
    rebound_60s_ratio: Optional[float] = None
    created_at: Optional[datetime] = None

    @property
    def high_rebound_5s(self) -> Optional[float]:
        return self.rebound_5s_high

    @high_rebound_5s.setter
    def high_rebound_5s(self, value: Optional[float]):
        self.rebound_5s_high = value

    @property
    def high_rebound_15s(self) -> Optional[float]:
        return self.rebound_15s_high

    @high_rebound_15s.setter
    def high_rebound_15s(self, value: Optional[float]):
        self.rebound_15s_high = value

    @property
    def high_rebound_30s(self) -> Optional[float]:
        return self.rebound_30s_high

    @high_rebound_30s.setter
    def high_rebound_30s(self, value: Optional[float]):
        self.rebound_30s_high = value

    @property
    def high_rebound_60s(self) -> Optional[float]:
        return self.rebound_60s_high

    @high_rebound_60s.setter
    def high_rebound_60s(self, value: Optional[float]):
        self.rebound_60s_high = value

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "exchange": self.exchange,
            "symbol": self.symbol,
            "t0_time": self.t0_time.isoformat() if self.t0_time else None,
            "funding_rate": self.funding_rate,
            "reference_price": self.reference_price,
            "low_5s": self.low_5s,
            "low_15s": self.low_15s,
            "low_30s": self.low_30s,
            "low_60s": self.low_60s,
            "low_5s_ms": self.low_5s_ms,
            "low_15s_ms": self.low_15s_ms,
            "low_30s_ms": self.low_30s_ms,
            "low_60s_ms": self.low_60s_ms,
            "drop_5s_pct": self.drop_5s_pct,
            "drop_15s_pct": self.drop_15s_pct,
            "drop_30s_pct": self.drop_30s_pct,
            "drop_60s_pct": self.drop_60s_pct,
            "drop_5s_multiple": self.drop_5s_multiple,
            "drop_15s_multiple": self.drop_15s_multiple,
            "drop_30s_multiple": self.drop_30s_multiple,
            "drop_60s_multiple": self.drop_60s_multiple,
            "rebound_5s_high": self.rebound_5s_high,
            "rebound_15s_high": self.rebound_15s_high,
            "rebound_30s_high": self.rebound_30s_high,
            "rebound_60s_high": self.rebound_60s_high,
            "rebound_5s_ms": self.rebound_5s_ms,
            "rebound_15s_ms": self.rebound_15s_ms,
            "rebound_30s_ms": self.rebound_30s_ms,
            "rebound_60s_ms": self.rebound_60s_ms,
            "rebound_5s_pct": self.rebound_5s_pct,
            "rebound_15s_pct": self.rebound_15s_pct,
            "rebound_30s_pct": self.rebound_30s_pct,
            "rebound_60s_pct": self.rebound_60s_pct,
            "rebound_5s_ratio": self.rebound_5s_ratio,
            "rebound_15s_ratio": self.rebound_15s_ratio,
            "rebound_30s_ratio": self.rebound_30s_ratio,
            "rebound_60s_ratio": self.rebound_60s_ratio,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }
