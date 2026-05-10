"""Realized-volatility regime tracker.

Two exponentially-weighted variance estimators over per-tick log-returns:

* **fast** (default half-life ~5 s of trading at liquid symbol tick-rates)
  captures the current regime.
* **slow** (default half-life ~60 s) captures the ambient baseline regime.

The ``rv_regime`` is the ratio of their realized vols (``sqrt(var)``), clamped
to a user-configurable range. A regime of ``> 1`` means "market is more
volatile than baseline right now"; a regime of ``< 1`` means "quieter than
baseline".

Funding-event consumers use ``rv_regime`` to scale two sensitivities:

1. VPIN toxicity thresholds (``vpin_high`` / ``vpin_mid``) -- during a
   high-RV event the bar for "informed flow" must be raised, otherwise the
   gate blocks *all* signals exactly when the strategy wants to trade.
2. The rolling-extrema guard (``_EXTREMA_GUARD``) for the "price did not
   break the local low/high" exhaustion criterion -- in a high-RV event the
   absolute wiggle of the spot price is much larger, so a fixed
   ``1e-4`` relative guard becomes a rounding error.

The math is the classical uncentered EWMA of squared log-returns (same
formulation as the BVC sigma tracker in ``vpin.py``)::

    ewma_r2_i = (1 - lambda) * ewma_r2_{i-1} + lambda * r_i^2
    sigma     = sqrt(ewma_r2)

Uncentered (mean-zero assumption) is appropriate at tick scale: drift is
negligible over milliseconds and the centered West-style variance would
collapse to zero during a sustained one-directional burst -- precisely the
funding-event signature we need to detect.

Per-tick log-returns are ``ln(price_i / price_{i-1})`` (no bucketing).

Numerics
--------
* The first return seeds the EWMA with ``r^2`` (no initial-bias toward 0).
* We guard against zero / negative prices and non-finite log-returns to
  avoid poisoning the EWMA on malformed tick feeds.
"""

from __future__ import annotations

import math
from typing import Optional

_VAR_EPS = 1e-24


class _EWMA_R2:
    """Single-pass uncentered EWMA of squared scalar observations.

    Used for per-tick log-returns under the mean-zero assumption appropriate
    at tick scale. Consistent with ``vpin.BVCSigmaTracker``.
    """

    __slots__ = ("_lambda", "_r2", "_n")

    def __init__(self, lambda_: float) -> None:
        if not (0.0 < lambda_ < 1.0):
            raise ValueError("lambda must be in (0, 1)")
        self._lambda = lambda_
        self._r2 = 0.0
        self._n = 0

    def update(self, r: float) -> None:
        r2 = r * r
        if self._n == 0:
            self._r2 = r2  # seed to avoid initial bias toward 0
        else:
            self._r2 = (1.0 - self._lambda) * self._r2 + self._lambda * r2
        self._n += 1

    @property
    def var(self) -> float:
        return self._r2

    @property
    def count(self) -> int:
        return self._n

    def reset(self) -> None:
        self._r2 = 0.0
        self._n = 0


class RealizedVolTracker:
    """Tracks realized-volatility regime via fast / slow EWMA variances.

    Inputs
    ------
    price : float
        Last trade price of the tick. Must be > 0 for the return to count.

    Output
    ------
    ``rv_regime`` in the closed interval ``[min_regime, max_regime]``. Equals
    ``1.0`` while warming up (``count < min_returns``) so downstream scaling
    becomes a no-op before enough data is available.
    """

    __slots__ = (
        "_fast",
        "_slow",
        "_last_price",
        "_min_returns",
        "_min_regime",
        "_max_regime",
    )

    def __init__(
        self,
        fast_lambda: float,
        slow_lambda: float,
        *,
        min_returns: int = 30,
        regime_range: tuple[float, float] = (0.5, 4.0),
    ) -> None:
        if not (0.0 < fast_lambda < 1.0):
            raise ValueError("fast_lambda must be in (0, 1)")
        if not (0.0 < slow_lambda < 1.0):
            raise ValueError("slow_lambda must be in (0, 1)")
        if fast_lambda <= slow_lambda:
            raise ValueError("fast_lambda must be > slow_lambda")
        if min_returns < 2:
            raise ValueError("min_returns must be >= 2")
        lo, hi = regime_range
        if not (0.0 < lo <= 1.0 <= hi):
            raise ValueError("regime_range must satisfy 0 < lo <= 1 <= hi")
        self._fast = _EWMA_R2(fast_lambda)
        self._slow = _EWMA_R2(slow_lambda)
        self._last_price: Optional[float] = None
        self._min_returns = int(min_returns)
        self._min_regime = float(lo)
        self._max_regime = float(hi)

    def on_price(self, price: float) -> None:
        """Observe a new trade price and update both EWMAs on the log-return."""
        if price <= 0.0 or not math.isfinite(price):
            return  # ignore malformed tick
        prev = self._last_price
        self._last_price = price
        if prev is None:
            return
        try:
            r = math.log(price / prev)
        except ValueError:
            return
        if not math.isfinite(r):
            return
        self._fast.update(r)
        self._slow.update(r)

    @property
    def is_ready(self) -> bool:
        return self._fast.count >= self._min_returns and self._slow.count >= self._min_returns

    @property
    def regime(self) -> float:
        """Clamped ``sqrt(fast_var / slow_var)``; ``1.0`` while warming up."""
        if not self.is_ready:
            return 1.0
        slow_var = self._slow.var
        fast_var = self._fast.var
        if slow_var <= _VAR_EPS:
            return self._max_regime if fast_var > _VAR_EPS else 1.0
        ratio = math.sqrt(max(fast_var, 0.0) / slow_var)
        if ratio < self._min_regime:
            return self._min_regime
        if ratio > self._max_regime:
            return self._max_regime
        return ratio

    @property
    def fast_var(self) -> float:
        return self._fast.var

    @property
    def slow_var(self) -> float:
        return self._slow.var

    @property
    def count(self) -> int:
        return self._fast.count

    def reset(self) -> None:
        self._fast.reset()
        self._slow.reset()
        self._last_price = None
