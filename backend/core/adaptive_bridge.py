"""Optional bridge between Bybit W strategy events and adaptive-sdk."""

from __future__ import annotations

import logging
import sys
from types import SimpleNamespace
from pathlib import Path
from typing import Any, Optional

from storage.models import OrderBookDepthSnapshot

logger = logging.getLogger(__name__)

_VALID_MODES = {"off", "log_only", "guard"}


class AdaptiveBridge:
    """Small fail-open adapter for the standalone adaptive SDK."""

    def __init__(
        self,
        mode: str = "log_only",
        *,
        sdk: Any = None,
        sell_z_exit_threshold: float = 2.5,
        vpin_exit_threshold: float = 0.75,
    ):
        mode_text = str(mode or "log_only").lower()
        if mode_text not in _VALID_MODES:
            raise ValueError("Adaptive SDK mode must be off, log_only, or guard")
        self.mode = mode_text
        self._sdk = sdk
        self._registered: set[str] = set()
        self.sell_z_exit_threshold = float(sell_z_exit_threshold)
        self.vpin_exit_threshold = float(vpin_exit_threshold)
        self._types = None

        if self.mode != "off" and self._sdk is None:
            self._sdk, self._types = self._load_sdk()

    @property
    def enabled(self) -> bool:
        return self.mode != "off"

    def on_trade(self, event: dict) -> Any:
        if not self.enabled:
            return None
        try:
            self._ensure_symbol(str(event.get("symbol", "")).upper())
            types_mod = self._sdk_types()
            side = str(event.get("side", "")).lower()
            tick = types_mod.TradeTick(
                symbol=str(event.get("symbol", "")).upper(),
                price=float(event.get("price", 0) or 0),
                quantity=float(event.get("quantity", 0) or 0),
                # Bybit publicTrade S is treated as taker side. Sell taker
                # means seller aggressor, so the buyer was maker.
                is_buyer_maker=(side == "sell"),
                timestamp=float(event.get("timestamp", 0) or 0),
            )
            return self._sdk.on_trade(tick)
        except Exception as exc:
            logger.exception("Adaptive SDK trade bridge failed: %s", exc)
            return None

    def on_book(self, snapshot: OrderBookDepthSnapshot) -> None:
        if not self.enabled:
            return
        try:
            self._ensure_symbol(snapshot.symbol)
            types_mod = self._sdk_types()
            book = types_mod.BookSnapshot(
                symbol=snapshot.symbol,
                best_bid=snapshot.best_bid,
                best_ask=snapshot.best_ask,
                bid_vol=snapshot.best_bid_qty,
                ask_vol=snapshot.best_ask_qty,
                timestamp=float(snapshot.timestamp),
            )
            self._sdk.on_book_update(book)
        except Exception as exc:
            logger.exception("Adaptive SDK book bridge failed: %s", exc)

    def state(self, symbol: str) -> dict:
        if not self.enabled:
            return {"mode": self.mode, "enabled": False}
        try:
            self._ensure_symbol(str(symbol).upper())
            state = self._sdk.get_state(str(symbol).upper())
            return {
                "mode": self.mode,
                "enabled": True,
                "is_ready": bool(getattr(state, "is_ready", False)),
                "vpin": float(getattr(state, "vpin", 0.0) or 0.0),
                "sell_exhaustion_z": float(getattr(state, "sell_exhaustion_z", 0.0) or 0.0),
                "buy_exhaustion_z": float(getattr(state, "buy_exhaustion_z", 0.0) or 0.0),
                "pending_signals_count": int(getattr(state, "pending_signals_count", 0) or 0),
                "buckets_filled": int(getattr(state, "buckets_filled", 0) or 0),
            }
        except Exception as exc:
            logger.exception("Adaptive SDK state bridge failed: %s", exc)
            return {"mode": self.mode, "enabled": True, "error": str(exc)}

    def exit_guard(self, symbol: str, context: Optional[dict] = None) -> Optional[str]:
        if self.mode != "guard":
            return None
        state = self.state(symbol)
        if state.get("error") or not state.get("is_ready"):
            return None
        if float(state.get("sell_exhaustion_z", 0.0)) >= self.sell_z_exit_threshold:
            return "sdk_sell_flow_continuation"
        if float(state.get("vpin", 0.0)) >= self.vpin_exit_threshold:
            return "sdk_toxic_flow"
        return None

    def _ensure_symbol(self, symbol: str) -> None:
        if not symbol or symbol in self._registered:
            return
        self._sdk.register_symbol(symbol)
        self._registered.add(symbol)

    def _sdk_types(self):
        if self._types is not None:
            return self._types
        _, self._types = self._load_sdk()
        return self._types

    @staticmethod
    def _load_sdk():
        sdk_root = Path(__file__).resolve().parents[2] / "adaptive-sdk"
        sdk_root_text = str(sdk_root)
        if sdk_root_text not in sys.path:
            sys.path.insert(0, sdk_root_text)
        from adaptive_sdk import AdaptiveAnalyticsSDK, BookSnapshot, GlobalConfig, TradeTick

        types_mod = SimpleNamespace(
            BookSnapshot=BookSnapshot,
            TradeTick=TradeTick,
        )
        return AdaptiveAnalyticsSDK(GlobalConfig()), types_mod
