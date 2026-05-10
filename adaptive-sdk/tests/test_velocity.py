"""Tests for the Z-flow velocity pathway (ExhaustionDetector + SDK wiring)."""

from __future__ import annotations

import random

import pytest

from adaptive_sdk.exhaustion import ExhaustionDetector
from adaptive_sdk.sdk import AdaptiveAnalyticsSDK
from adaptive_sdk.types import (
    BucketFillMode,
    BucketSizePolicy,
    ClassificationMode,
    ExhaustionType,
    GlobalConfig,
    SymbolConfig,
    TradeTick,
)


def _tick(symbol: str, price: float, qty: float, buyer_aggr: bool, ts: float) -> TradeTick:
    return TradeTick(
        symbol=symbol,
        price=price,
        quantity=qty,
        is_buyer_maker=not buyer_aggr,
        timestamp=ts,
    )


def _funding_cfg(**overrides) -> SymbolConfig:
    base = dict(
        classification_mode=ClassificationMode.TRADE_SIGN,
        bucket_fill_mode=BucketFillMode.EXACT_FILL,
        bucket_policy=BucketSizePolicy.FIXED,
        fixed_bucket_size=10.0,
        vpin_window=10,
        min_buckets_for_vpin=5,
        min_ticks_for_z=50,
        price_extrema_window_ms=3000,
        flow_window_ms=200,
        flow_lambda=0.3,
        vpin_mid=0.3,
        vpin_high=0.9,
        z_thresholds=(0.5, 1.0, 1.5),
        z_scale=0.3,
        velocity_thresholds=(0.5, 1.0, 1.5),
        z_floor=0.3,
        velocity_lambda=0.3,
    )
    base.update(overrides)
    return SymbolConfig(**base)


# ---------------------------------------------------------------------------
# ExhaustionDetector: velocity mechanics
# ---------------------------------------------------------------------------


def test_velocity_returns_zero_before_two_ticks():
    cfg = _funding_cfg()
    det = ExhaustionDetector(cfg)
    assert det.z_buy_velocity == 0.0
    assert det.z_sell_velocity == 0.0
    det.on_trade(_tick("X", 100.0, 1.0, True, 0.0))
    # Single tick: no dZ/dt available yet.
    assert det.z_buy_velocity == 0.0
    assert det.z_sell_velocity == 0.0


def test_velocity_tracks_sign_of_recent_z_change():
    """Velocity EWMA tracks the sign of ``d(z_sell)/dt`` once dominated by recent samples.

    We pick a high ``velocity_lambda`` so the final in-window ticks dominate
    the EWMA and the test is independent of pre-burst warmup. The structural
    guarantee: if the *last* pair of ticks (with the EWMA near single-sample
    weight) corresponds to z_sell rising, velocity must be positive.
    """
    cfg = _funding_cfg(
        min_ticks_for_z=2,
        flow_window_ms=100,
        flow_lambda=0.5,
        velocity_lambda=0.95,  # heavy recency weighting
    )
    det = ExhaustionDetector(cfg)

    # Warmup: fill a few complete windows with light sell volume.
    ts = 0.0
    for _ in range(20):
        det.on_trade(_tick("X", 100.0, 0.2, False, ts))
        ts += 0.05

    # Roll to a fresh window start.
    while ts - int(ts / 0.1) * 0.1 > 1e-9:
        ts += 0.001

    # Inside a single window: two sell ticks, the second MUCH bigger -> z_sell
    # mechanically rises between them -> the last-sample velocity sample is
    # positive and, given velocity_lambda=0.95, dominates the EWMA.
    det.on_trade(_tick("X", 100.0, 0.1, False, ts))
    z_before = det.z_sell_flow
    det.on_trade(_tick("X", 100.0, 5.0, False, ts + 0.005))
    z_after = det.z_sell_flow

    assert z_after > z_before
    assert det.z_sell_velocity > 0.0


def test_velocity_ignores_duplicate_timestamp_ticks():
    cfg = _funding_cfg(min_ticks_for_z=2)
    det = ExhaustionDetector(cfg)
    det.on_trade(_tick("X", 100.0, 1.0, False, 0.0))
    det.on_trade(_tick("X", 100.0, 1.0, False, 0.0))  # dt == 0 -> skipped
    # No velocity sample from the second tick (dt == 0). Should remain 0.
    assert det.z_sell_velocity == 0.0


# ---------------------------------------------------------------------------
# SDK: velocity-triggered path
# ---------------------------------------------------------------------------


def _drive_warmup_calm(sdk, symbol: str, n: int = 200, start_ts: float = 0.0) -> float:
    random.seed(11)
    ts = start_ts
    for i in range(n):
        side = (i % 2 == 0)
        price = 100.0 + (i % 5) * 0.01 + random.uniform(-0.005, 0.005)
        qty = 0.25 + random.uniform(0.0, 0.2)
        sdk.on_trade(_tick(symbol, price, qty, side, ts))
        ts += 0.02
    return ts


def test_velocity_trigger_fires_on_rising_sell_burst():
    cfg = _funding_cfg()
    sdk = AdaptiveAnalyticsSDK(GlobalConfig())
    sdk.register_symbol("X", cfg)

    ts = _drive_warmup_calm(sdk, "X")
    # Sustained, accelerating sell burst above the local low.
    sig = None
    for _ in range(100):
        sig = sdk.on_trade(_tick("X", 100.10, 5.0, False, ts))
        ts += 0.01
        if sig is not None:
            break
    assert sig is not None
    # Funding-mode primary sell exhaustion.
    assert sig.exhaustion_type == ExhaustionType.SELL_EXHAUSTION


def test_velocity_trigger_suppressed_when_z_floor_not_met():
    """With a very high ``z_floor``, velocity alone should NOT be enough."""
    cfg = _funding_cfg(z_floor=1e6)  # impossibly high floor -> never fire
    sdk = AdaptiveAnalyticsSDK(GlobalConfig())
    sdk.register_symbol("X", cfg)
    ts = _drive_warmup_calm(sdk, "X")

    for _ in range(200):
        sig = sdk.on_trade(_tick("X", 100.10, 5.0, False, ts))
        ts += 0.01
        assert sig is None


def test_legacy_z_threshold_path_still_works_when_velocity_disabled():
    cfg = _funding_cfg(velocity_thresholds=None)  # disables velocity path
    sdk = AdaptiveAnalyticsSDK(GlobalConfig())
    sdk.register_symbol("X", cfg)
    ts = _drive_warmup_calm(sdk, "X")

    fired = False
    for _ in range(300):
        sig = sdk.on_trade(_tick("X", 100.10, 5.0, False, ts))
        ts += 0.01
        if sig is not None:
            fired = True
            assert sig.exhaustion_type == ExhaustionType.SELL_EXHAUSTION
            break
    assert fired, "legacy Z-threshold path regressed"
