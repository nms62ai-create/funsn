"""Bridge between exchange event streams and the adaptive-sdk.

Historically this adapter was used in two modes by the Bybit W strategy:

* ``log_only`` -- observe telemetry only, never influence executor decisions.
* ``guard``    -- additionally publish ``exit_guard(symbol)`` hints so the
  executor can flatten on a toxicity spike.

Starting with the v1.2 SDK (PR #2) and in preparation for the new "S" SDK
strategy (PR #4) the bridge is extended with two new responsibilities:

* **Entry-signal channel.** ``on_trade`` now buffers each emitted SDK signal
  in a per-symbol deque keyed by the original ``signal_id``. Downstream
  executors pop signals via :meth:`consume_entry_signal` with an optional
  ``direction`` filter (``SELL_EXHAUSTION`` for the negative-funding long
  setup; other directions are kept only as telemetry and never returned).
* **Outcome loop.** :meth:`report_outcome` forwards a post-trade result
  (pnl / fees / slippage / mfe / mae / holding_ms) to the SDK's MAB. Without
  this the bandit never learns -- arms stay on priors and ``select_arm``
  becomes effectively uniform.

Thread-safety
-------------
All ingress points (``on_trade``, ``on_book``) are assumed to run on a single
asyncio event loop (the same one that drives the executor). The entry-signal
deque and pending-index are plain Python structures; concurrent access from a
thread pool is not supported by design.
"""

from __future__ import annotations

import logging
import sys
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Deque, Dict, Iterable, Optional

from storage.models import OrderBookDepthSnapshot

logger = logging.getLogger(__name__)

_VALID_MODES = {"off", "log_only", "guard"}

# Public direction strings (names of SDK ExhaustionType enum).
DIRECTION_SELL_EXHAUSTION = "SELL_EXHAUSTION"
DIRECTION_BUY_EXHAUSTION = "BUY_EXHAUSTION"


@dataclass(slots=True)
class BufferedSignal:
    """Executor-friendly view of an SDK :class:`Signal`.

    Intentionally decoupled from the SDK's frozen dataclass so the bridge
    can be unit-tested without importing ``adaptive_sdk`` on every call
    path. The ``raw`` attribute keeps a reference to the original SDK signal
    for code that wants the full :class:`MetricsSnapshot`.
    """

    signal_id: str
    symbol: str
    direction: str                 # "SELL_EXHAUSTION" or "BUY_EXHAUSTION"
    confidence: float
    timestamp: float
    arm_id: int
    vpin: float
    raw: Any = None


class AdaptiveBridge:
    """Small fail-open adapter for the standalone adaptive SDK."""

    def __init__(
        self,
        mode: str = "log_only",
        *,
        sdk: Any = None,
        sell_z_exit_threshold: float = 2.5,
        vpin_exit_threshold: float = 0.75,
        entry_buffer_size: int = 16,
    ):
        mode_text = str(mode or "log_only").lower()
        if mode_text not in _VALID_MODES:
            raise ValueError("Adaptive SDK mode must be off, log_only, or guard")
        if entry_buffer_size < 1:
            raise ValueError("entry_buffer_size must be >= 1")
        self.mode = mode_text
        self._sdk = sdk
        self._registered: set[str] = set()
        self.sell_z_exit_threshold = float(sell_z_exit_threshold)
        self.vpin_exit_threshold = float(vpin_exit_threshold)
        self._types = None
        self._entry_buffer_size = int(entry_buffer_size)
        # Per-symbol deques of unconsumed entry signals.
        self._entry_buffers: Dict[str, Deque[BufferedSignal]] = {}
        # Every signal we have seen (until ``report_outcome`` resolves or it
        # is evicted from the SDK via TTL). Keyed by signal_id. Mapping the
        # symbol here lets ``report_outcome`` forward to the right SDK context
        # even if the caller does not remember which symbol a signal belongs
        # to; and it guards against a cross-symbol mismatch.
        self._pending_index: Dict[str, str] = {}
        # Observability counters (exposed via ``stats()``).
        self._counters: Dict[str, int] = {
            "signals_total": 0,
            "signals_sell": 0,
            "signals_buy": 0,
            "signals_consumed": 0,
            "signals_dropped_buffer_full": 0,
            "outcomes_reported": 0,
            "outcomes_unknown_signal": 0,
        }

        if self.mode != "off" and self._sdk is None:
            self._sdk, self._types = self._load_sdk()

    @property
    def enabled(self) -> bool:
        return self.mode != "off"

    # ------------------------------------------------------------------
    # Ingress
    # ------------------------------------------------------------------

    def on_trade(self, event: dict) -> Any:
        if not self.enabled:
            return None
        try:
            symbol = str(event.get("symbol", "")).upper()
            self._ensure_symbol(symbol)
            types_mod = self._sdk_types()
            side = str(event.get("side", "")).lower()
            tick = types_mod.TradeTick(
                symbol=symbol,
                price=float(event.get("price", 0) or 0),
                quantity=float(event.get("quantity", 0) or 0),
                # Bybit publicTrade S is treated as taker side. Sell taker
                # means seller aggressor, so the buyer was maker.
                is_buyer_maker=(side == "sell"),
                timestamp=float(event.get("timestamp", 0) or 0),
            )
            signal = self._sdk.on_trade(tick)
        except Exception as exc:
            logger.exception("Adaptive SDK trade bridge failed: %s", exc)
            return None

        if signal is None:
            return None
        try:
            self._buffer_entry_signal(signal)
        except Exception as exc:
            # Failing to buffer must not break telemetry/guard paths.
            logger.exception("Adaptive SDK entry buffer failed: %s", exc)
        return signal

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

    # ------------------------------------------------------------------
    # State & guard queries
    # ------------------------------------------------------------------

    def state(self, symbol: str) -> dict:
        if not self.enabled:
            return {"mode": self.mode, "enabled": False}
        try:
            symbol_up = str(symbol).upper()
            self._ensure_symbol(symbol_up)
            state = self._sdk.get_state(symbol_up)
            out = {
                "mode": self.mode,
                "enabled": True,
                "is_ready": bool(getattr(state, "is_ready", False)),
                "vpin": float(getattr(state, "vpin", 0.0) or 0.0),
                "sell_exhaustion_z": float(getattr(state, "sell_exhaustion_z", 0.0) or 0.0),
                "buy_exhaustion_z": float(getattr(state, "buy_exhaustion_z", 0.0) or 0.0),
                "pending_signals_count": int(getattr(state, "pending_signals_count", 0) or 0),
                "buckets_filled": int(getattr(state, "buckets_filled", 0) or 0),
            }
            # Optional telemetry fields introduced in SDK v1.2; fall back to
            # safe defaults on older SDKs so downstream code can rely on them.
            out["rv_regime"] = float(getattr(state, "rv_regime", 1.0) or 1.0)
            out["sell_exhaustion_z_velocity"] = float(
                getattr(state, "sell_exhaustion_z_velocity", 0.0) or 0.0
            )
            out["buy_exhaustion_z_velocity"] = float(
                getattr(state, "buy_exhaustion_z_velocity", 0.0) or 0.0
            )
            return out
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

    # ------------------------------------------------------------------
    # Entry-signal channel
    # ------------------------------------------------------------------

    def consume_entry_signal(
        self,
        symbol: str,
        *,
        direction: Optional[str] = DIRECTION_SELL_EXHAUSTION,
        min_confidence: float = 0.0,
        drain_others: bool = True,
    ) -> Optional[BufferedSignal]:
        """Pop the oldest buffered signal matching ``direction``.

        Parameters
        ----------
        symbol:
            Normalized upper-case symbol.
        direction:
            Required ``BufferedSignal.direction`` value. The default
            ``"SELL_EXHAUSTION"`` corresponds to the negative-funding long
            setup; pass ``None`` to accept any direction.
        min_confidence:
            Minimum ``BufferedSignal.confidence`` required to return the
            entry. Non-matching signals below the floor are discarded
            (they are stale by the time the executor polls again).
        drain_others:
            When ``True`` (default), signals that do not match ``direction``
            are silently dropped while scanning the deque; this keeps the
            queue small because in the production funding-mode setup only
            ``SELL_EXHAUSTION`` is actionable. Set ``False`` to preserve
            them (useful in tests that want to observe full ordering).

        Returns the oldest matching signal or ``None``.
        """
        buf = self._entry_buffers.get(str(symbol).upper())
        if not buf:
            return None
        # We must mutate the deque while iterating, so pop-scan-requeue.
        requeue: list[BufferedSignal] = []
        found: Optional[BufferedSignal] = None
        while buf:
            sig = buf.popleft()
            if direction is not None and sig.direction != direction:
                if drain_others:
                    continue
                requeue.append(sig)
                continue
            if sig.confidence < float(min_confidence):
                # Under the floor: drop entirely (too stale to re-try later).
                continue
            found = sig
            break
        # Put the unconsumed (possibly non-matching) signals back in order.
        for s in reversed(requeue):
            buf.appendleft(s)
        if found is not None:
            self._counters["signals_consumed"] += 1
        return found

    def peek_entry_signals(self, symbol: str) -> list[BufferedSignal]:
        """Return (without removing) the currently buffered signals for ``symbol``."""
        buf = self._entry_buffers.get(str(symbol).upper())
        if not buf:
            return []
        return list(buf)

    def clear_entry_buffer(self, symbol: Optional[str] = None) -> None:
        """Drop all buffered entry signals (``None`` -> all symbols)."""
        if symbol is None:
            self._entry_buffers.clear()
            return
        self._entry_buffers.pop(str(symbol).upper(), None)

    # ------------------------------------------------------------------
    # Outcome loop
    # ------------------------------------------------------------------

    def report_outcome(
        self,
        *,
        signal_id: str,
        pnl: float,
        mfe: float = 0.0,
        mae: float = 0.0,
        fees: float = 0.0,
        slippage: float = 0.0,
        holding_time_ms: float = 0.0,
        symbol: Optional[str] = None,
    ) -> bool:
        """Forward a post-trade outcome to the SDK's MAB. Idempotent.

        ``symbol`` is optional: if omitted the bridge looks the id up in its
        own pending index. Supplying ``symbol`` adds a cross-check (returns
        False on mismatch without calling the SDK). Returns True if the SDK
        applied an update, False otherwise.
        """
        if not self.enabled or self._sdk is None:
            return False
        resolved_symbol = self._pending_index.get(signal_id)
        if symbol is not None:
            symbol_up = str(symbol).upper()
            if resolved_symbol is not None and resolved_symbol != symbol_up:
                self._counters["outcomes_unknown_signal"] += 1
                return False
            # Trust the caller if we evicted the id from our local index.
            resolved_symbol = resolved_symbol or symbol_up
        if resolved_symbol is None:
            self._counters["outcomes_unknown_signal"] += 1
            return False
        try:
            types_mod = self._sdk_types()
            outcome = types_mod.Outcome(
                signal_id=signal_id,
                pnl=float(pnl),
                mfe=float(mfe),
                mae=float(mae),
                fees=float(fees),
                slippage=float(slippage),
                holding_time_ms=float(holding_time_ms),
            )
            ok = bool(self._sdk.report_outcome(resolved_symbol, outcome))
        except Exception as exc:
            logger.exception("Adaptive SDK outcome bridge failed: %s", exc)
            return False
        if ok:
            self._counters["outcomes_reported"] += 1
            self._pending_index.pop(signal_id, None)
        else:
            self._counters["outcomes_unknown_signal"] += 1
        return ok

    # ------------------------------------------------------------------
    # Diagnostics
    # ------------------------------------------------------------------

    def stats(self) -> dict:
        """Return a shallow copy of the internal counters for logging/UI."""
        return dict(self._counters)

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _buffer_entry_signal(self, signal: Any) -> None:
        """Extract a :class:`BufferedSignal` from the raw SDK signal and enqueue."""
        exhaustion_type = getattr(signal, "exhaustion_type", None)
        direction_name = getattr(exhaustion_type, "name", None) or str(exhaustion_type)
        if direction_name not in (DIRECTION_SELL_EXHAUSTION, DIRECTION_BUY_EXHAUSTION):
            return  # unknown enum value -- safer to skip than to persist
        symbol = str(getattr(signal, "symbol", "")).upper()
        if not symbol:
            return
        buffered = BufferedSignal(
            signal_id=str(getattr(signal, "signal_id", "")),
            symbol=symbol,
            direction=direction_name,
            confidence=float(getattr(signal, "confidence", 0.0) or 0.0),
            timestamp=float(getattr(signal, "timestamp", 0.0) or 0.0),
            arm_id=int(getattr(signal, "arm_id", 0) or 0),
            vpin=float(getattr(getattr(signal, "metrics", None), "vpin", 0.0) or 0.0),
            raw=signal,
        )
        if not buffered.signal_id:
            return
        buf = self._entry_buffers.setdefault(symbol, deque(maxlen=self._entry_buffer_size))
        if len(buf) >= buf.maxlen:
            dropped = buf[0]
            self._pending_index.pop(dropped.signal_id, None)
            self._counters["signals_dropped_buffer_full"] += 1
        buf.append(buffered)
        self._pending_index[buffered.signal_id] = symbol
        self._counters["signals_total"] += 1
        if buffered.direction == DIRECTION_SELL_EXHAUSTION:
            self._counters["signals_sell"] += 1
        else:
            self._counters["signals_buy"] += 1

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
        from adaptive_sdk import (
            AdaptiveAnalyticsSDK,
            BookSnapshot,
            GlobalConfig,
            Outcome,
            TradeTick,
        )

        types_mod = SimpleNamespace(
            BookSnapshot=BookSnapshot,
            Outcome=Outcome,
            TradeTick=TradeTick,
        )
        return AdaptiveAnalyticsSDK(GlobalConfig()), types_mod
