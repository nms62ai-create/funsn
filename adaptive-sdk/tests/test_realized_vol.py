"""Tests for RealizedVolTracker (fast/slow EWMA + clamped regime)."""

from __future__ import annotations

import math

import pytest

from adaptive_sdk.realized_vol import RealizedVolTracker


def test_rv_tracker_rejects_invalid_lambdas():
    with pytest.raises(ValueError):
        RealizedVolTracker(fast_lambda=0.0, slow_lambda=0.01, min_returns=2)
    with pytest.raises(ValueError):
        RealizedVolTracker(fast_lambda=1.0, slow_lambda=0.01, min_returns=2)
    with pytest.raises(ValueError):
        RealizedVolTracker(fast_lambda=0.01, slow_lambda=0.05, min_returns=2)  # fast must exceed slow
    with pytest.raises(ValueError):
        RealizedVolTracker(fast_lambda=0.2, slow_lambda=0.05, min_returns=1)   # min_returns >= 2
    with pytest.raises(ValueError):
        RealizedVolTracker(fast_lambda=0.2, slow_lambda=0.05, min_returns=3, regime_range=(1.5, 3.0))


def test_rv_tracker_returns_neutral_regime_during_warmup():
    tr = RealizedVolTracker(fast_lambda=0.3, slow_lambda=0.05, min_returns=10)
    for p in [100.0, 100.1, 99.95, 100.2, 100.05]:
        tr.on_price(p)
    # Fewer than min_returns returns -> not ready, regime == 1.0
    assert tr.is_ready is False
    assert tr.regime == 1.0


def test_rv_tracker_regime_rises_when_fast_var_exceeds_slow():
    tr = RealizedVolTracker(fast_lambda=0.4, slow_lambda=0.02, min_returns=5, regime_range=(0.5, 4.0))

    # Calm baseline: 100 tiny returns.
    price = 100.0
    for _ in range(200):
        price *= 1.0 + 1e-5  # steady drift, tiny squared returns
        tr.on_price(price)

    regime_calm = tr.regime

    # Now inject a burst: large returns that weigh the fast estimator heavily.
    for _ in range(30):
        price *= 1.0 + 0.01  # +1% per tick
        tr.on_price(price)

    regime_burst = tr.regime
    assert regime_burst > regime_calm
    # Must stay clamped at the configured maximum.
    assert regime_burst <= 4.0 + 1e-9


def test_rv_tracker_regime_is_clamped_below_one_in_quiet_mode():
    """Fast var noticeably under slow var -> regime < 1 (but clamped by lo)."""
    tr = RealizedVolTracker(fast_lambda=0.5, slow_lambda=0.01, min_returns=5, regime_range=(0.5, 4.0))

    price = 100.0
    # Initial burst to inflate the slow estimator.
    for _ in range(40):
        price *= 1.0 + 0.01
        tr.on_price(price)
    # Then freeze price (returns = 0) for a while -> fast var collapses.
    for _ in range(200):
        tr.on_price(price)  # log(price/price) = 0

    regime = tr.regime
    # EWVar collapses toward 0 on the fast side -> regime at or very near lo.
    assert 0.5 - 1e-9 <= regime <= 1.0


def test_rv_tracker_ignores_non_positive_prices_and_nonfinite():
    tr = RealizedVolTracker(fast_lambda=0.3, slow_lambda=0.05, min_returns=5)
    tr.on_price(100.0)
    tr.on_price(0.0)        # ignored
    tr.on_price(-5.0)       # ignored
    tr.on_price(float("nan"))  # ignored
    tr.on_price(float("inf"))  # ignored
    tr.on_price(100.5)       # first real return after 100.0
    # Only one real return has been applied; not enough for ready.
    assert tr.is_ready is False
    assert tr.count == 1


def test_rv_tracker_reset_restores_initial_state():
    tr = RealizedVolTracker(fast_lambda=0.4, slow_lambda=0.02, min_returns=5)
    for p in [100.0, 100.5, 101.0, 99.5, 100.2, 100.4]:
        tr.on_price(p)
    tr.reset()
    assert tr.count == 0
    assert tr.is_ready is False
    assert tr.regime == 1.0


def test_rv_tracker_regime_is_monotone_in_fast_var_with_fixed_slow():
    """Direct check of the regime formula: larger fast var -> larger regime."""

    def drive(scale: float) -> float:
        tr = RealizedVolTracker(fast_lambda=0.5, slow_lambda=0.02, min_returns=10, regime_range=(0.5, 10.0))
        price = 100.0
        # Identical slow-side history across calls (same calm tail).
        for _ in range(200):
            price *= 1.0 + 1e-5
            tr.on_price(price)
        for _ in range(40):
            price *= 1.0 + scale
            tr.on_price(price)
        return tr.regime

    r_small = drive(0.001)
    r_large = drive(0.01)
    assert r_large > r_small
