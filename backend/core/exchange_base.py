"""Abstract base class for exchange adapters."""

from abc import ABC, abstractmethod
from typing import Callable, Optional, Any
from storage.models import FundingRate, OrderBookSnapshot, OrderResult


class ExchangeAdapter(ABC):
    """Abstract interface for crypto exchange integration.

    Each exchange must implement two types of connections:
    - REST: For non-latency-critical operations (funding rates, leverage setup)
    - WebSocket: For latency-critical operations (orderbook, order placement)
    """

    def __init__(self, name: str):
        self.name = name
        self._api_key: Optional[str] = None
        self._api_secret: Optional[str] = None
        self._connected = False

    @property
    def is_connected(self) -> bool:
        return self._connected

    def set_credentials(self, api_key: str, api_secret: str):
        """Set API credentials (already decrypted)."""
        self._api_key = api_key
        self._api_secret = api_secret

    @property
    def has_credentials(self) -> bool:
        return bool(self._api_key and self._api_secret)

    # ─── REST operations (non-latency-critical) ──────────────

    @abstractmethod
    async def get_funding_rates(self) -> list[FundingRate]:
        """Get all current funding rates. No auth required."""
        ...

    @abstractmethod
    async def get_exchange_info(self, symbol: str) -> dict:
        """Get instrument info (tick size, lot size, etc.)."""
        ...

    @abstractmethod
    async def set_leverage(self, symbol: str, leverage: int) -> bool:
        """Set leverage for a symbol. Returns True on success."""
        ...

    @abstractmethod
    async def set_margin_type(self, symbol: str, margin_type: str) -> bool:
        """Set margin type (CROSSED). Returns True on success."""
        ...

    # ─── WebSocket operations (latency-critical) ─────────────

    @abstractmethod
    async def connect_orderbook(self, symbol: str,
                                 callback: Callable[[OrderBookSnapshot], Any]) -> None:
        """Subscribe to orderbook stream via WebSocket."""
        ...

    @abstractmethod
    async def disconnect_orderbook(self, symbol: str) -> None:
        """Unsubscribe from orderbook stream."""
        ...

    @abstractmethod
    async def connect_user_data(self,
                                 callback: Callable[[dict], Any]) -> None:
        """Subscribe to user data stream (order fills, account updates)."""
        ...

    @abstractmethod
    async def disconnect_user_data(self) -> None:
        """Unsubscribe from user data stream."""
        ...

    @abstractmethod
    async def place_limit_order(
        self,
        symbol: str,
        side: str,
        price: float,
        quantity: float,
        time_in_force: str = "GTC",
        reduce_only: bool = False,
    ) -> OrderResult:
        """Place a limit order. Uses WebSocket API for minimum latency."""
        ...

    @abstractmethod
    async def cancel_all_orders(self, symbol: str) -> bool:
        """Cancel all open orders for a symbol."""
        ...

    @abstractmethod
    async def market_close(self, symbol: str, side: str,
                            quantity: float,
                            suppress_reduceonly_reject_log: bool = False) -> OrderResult:
        """Close position with a market order."""
        ...

    async def get_order_status(self, symbol: str, order_id: str) -> Optional[OrderResult]:
        """Optional hook to query order status from exchange."""
        return None

    async def get_symbol_exposure(self, symbol: str) -> Optional[dict]:
        """Optional hook to query open orders and current position by symbol."""
        return None

    async def prepare_trading_channel(self, symbol: str) -> None:
        """Optional low-latency warmup hook before T0."""
        return None

    async def emergency_flatten(
        self,
        symbol_quantities: Optional[dict[str, float]] = None,
    ) -> dict:
        """Emergency stop hook: cancel all orders and close all positions."""
        return {
            "cancelled_symbols": 0,
            "closed_positions": 0,
            "errors": [],
        }

    # ─── Lifecycle ───────────────────────────────────────────

    @abstractmethod
    async def connect(self) -> None:
        """Initialize connections (HTTP session, etc.)."""
        ...

    @abstractmethod
    async def disconnect(self) -> None:
        """Clean up all connections."""
        ...

    def get_status(self) -> dict:
        """Get current connection status."""
        return {
            "exchange": self.name,
            "connected": self._connected,
            "has_credentials": self.has_credentials,
        }
