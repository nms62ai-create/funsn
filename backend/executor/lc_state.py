"""Liquidity Catch runtime state helpers."""

from dataclasses import dataclass
from typing import Optional


@dataclass
class LadderOrderState:
    """Tracks one ladder order during blackout inference and reconciliation."""

    price: float
    quantity: float
    order_id: Optional[str] = None
    client_order_id: Optional[str] = None
    inferred_filled: bool = False
    confirmed_filled_qty: float = 0.0


@dataclass
class ShadowPosition:
    """Tracks inferred and confirmed position state independently."""

    inferred_qty: float = 0.0
    inferred_value: float = 0.0
    confirmed_qty: float = 0.0
    confirmed_entry_price: float = 0.0

    @property
    def vwap(self) -> float:
        if self.inferred_qty <= 0:
            return 0.0
        return self.inferred_value / self.inferred_qty

    def apply_inferred_fill(self, order: LadderOrderState) -> bool:
        if order.inferred_filled:
            return False
        order.inferred_filled = True
        self.inferred_qty += float(order.quantity)
        self.inferred_value += float(order.price) * float(order.quantity)
        return True

    def reconcile(self, position_qty: float, entry_price: float) -> None:
        self.confirmed_qty = float(position_qty)
        self.confirmed_entry_price = float(entry_price)
