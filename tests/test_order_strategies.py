from executor.order_strategies import (
    calculate_aggressive_entry_price,
    calculate_aggressive_offset_ticks,
    calculate_close_price,
    calculate_entry_price,
    round_to_tick,
    select_trade_reference_price,
)
from storage.models import EntryStrategy


def test_round_to_tick_respects_tick_precision():
    assert round_to_tick(100.123, 0.01) == 100.12
    assert round_to_tick(100.126, 0.01) == 100.13
    assert round_to_tick(100.123456, 0.0001) == 100.1235
    assert round_to_tick(0.371405, 1e-05) == 0.37141


def test_round_to_tick_returns_original_for_non_positive_tick():
    assert round_to_tick(10.2345, 0) == 10.2345
    assert round_to_tick(10.2345, -1) == 10.2345


def test_calculate_entry_price_all_strategies():
    best_bid = 100.0
    best_ask = 100.2
    tick_size = 0.1

    assert calculate_entry_price(EntryStrategy.MID_SPREAD, best_bid, best_ask, tick_size) == 99.8
    assert calculate_entry_price(EntryStrategy.BEST_ASK, best_bid, best_ask, tick_size) == 100.2
    assert calculate_entry_price(EntryStrategy.ASK_MINUS_TICK, best_bid, best_ask, tick_size) == 100.1
    assert calculate_entry_price(EntryStrategy.BEST_BID, best_bid, best_ask, tick_size) == 100.0


def test_calculate_aggressive_offset_ticks_uses_spread_drift_and_staleness():
    diagnostics = calculate_aggressive_offset_ticks(
        best_bid=100.0,
        best_ask=100.2,
        tick_size=0.1,
        recent_bids=[
            (900, 100.7),
            (1100, 100.4),
            (1300, 100.2),
            (1490, 100.0),
        ],
        now_ms=1500,
        book_age_ms=140,
        mode="trade_v1",
    )

    assert diagnostics["spread_ticks"] == 2
    assert diagnostics["spread_component_ticks"] == 2
    assert diagnostics["move_250_ticks"] == 2
    assert diagnostics["move_500_ticks"] == 4
    assert diagnostics["move_500_component_ticks"] == 4
    assert diagnostics["move_1000_ticks"] == 7
    assert diagnostics["move_15000_ticks"] == 7
    assert diagnostics["stale_penalty_ticks"] == 2
    assert diagnostics["stale_extra_ticks"] == 0
    assert diagnostics["offset_ticks"] == 4


def test_calculate_aggressive_entry_price_uses_dynamic_offset():
    price, diagnostics = calculate_aggressive_entry_price(
        best_bid=100.0,
        best_ask=100.2,
        tick_size=0.1,
        recent_bids=[
            (900, 100.7),
            (1100, 100.4),
            (1300, 100.2),
            (1490, 100.0),
        ],
        now_ms=1500,
        book_age_ms=140,
        mode="trade_v1",
    )

    assert price == 99.6
    assert diagnostics["offset_ticks"] == 4


def test_calculate_aggressive_entry_price_uses_trade_reference_when_lower_than_book_bid():
    price, diagnostics = calculate_aggressive_entry_price(
        best_bid=100.0,
        best_ask=100.2,
        tick_size=0.1,
        trade_reference_price=99.7,
        recent_bids=[
            (900, 100.7),
            (1100, 100.4),
            (1300, 100.2),
            (1490, 100.0),
        ],
        now_ms=1500,
        book_age_ms=140,
        mode="trade_v1",
    )

    assert diagnostics["reference_price"] == 99.7
    assert diagnostics["offset_ticks"] == 4
    assert price == 99.3


def test_calculate_aggressive_entry_price_stale_v2_expands_offset_for_stale_signal():
    price, diagnostics = calculate_aggressive_entry_price(
        best_bid=100.0,
        best_ask=100.2,
        tick_size=0.1,
        trade_reference_price=99.8,
        recent_bids=[
            (1000, 102.4),
            (5000, 101.6),
            (14200, 101.0),
            (14990, 100.0),
        ],
        now_ms=15000,
        book_age_ms=900,
        signal_age_ms=850,
        mode="stale_v2",
    )

    assert diagnostics["mode"] == "stale_v2"
    assert diagnostics["signal_age_ms"] == 850
    assert diagnostics["move_1000_ticks"] == 10
    assert diagnostics["move_15000_ticks"] == 24
    assert diagnostics["stale_extra_ticks"] == 5
    assert diagnostics["offset_ticks"] == 20
    assert diagnostics["reference_price"] == 99.8
    assert price == 97.8


def test_stale_v2_ignores_15000_move_component_when_signal_is_fresh():
    diagnostics = calculate_aggressive_offset_ticks(
        best_bid=100.0,
        best_ask=100.1,
        tick_size=0.1,
        recent_bids=[
            (500, 102.4),
            (14900, 100.0),
            (14980, 100.0),
        ],
        now_ms=15000,
        book_age_ms=180,
        signal_age_ms=180,
        mode="stale_v2",
    )

    assert diagnostics["move_15000_ticks"] == 24
    assert diagnostics["move_15000_component_ticks"] == 0
    assert diagnostics["offset_ticks"] == 2


def test_select_trade_reference_price_stale_v2_ignores_15000_trade_when_signal_is_fresh():
    reference = select_trade_reference_price(
        best_bid=100.0,
        trade_low_250=None,
        trade_low_500=None,
        trade_low_1000=99.95,
        trade_low_15000=99.7,
        last_trade_price=99.9,
        last_trade_age_ms=2200,
        signal_age_ms=180,
        mode="stale_v2",
    )

    assert reference == 99.95


def test_select_trade_reference_price_stale_v2_uses_15000_trade_when_signal_is_stale():
    reference = select_trade_reference_price(
        best_bid=100.0,
        trade_low_250=None,
        trade_low_500=None,
        trade_low_1000=99.95,
        trade_low_15000=99.7,
        last_trade_price=99.9,
        last_trade_age_ms=2200,
        signal_age_ms=900,
        mode="stale_v2",
    )

    assert reference == 99.7


def test_calculate_close_price_uses_funding_formula():
    # close = entry * (1 - funding), rounded to tick
    assert calculate_close_price(100.0, 0.005, 0.01) == 99.5
    assert calculate_close_price(3210.1234, 0.004, 0.1) == 3197.3


def test_calculate_aggressive_entry_price_applies_manual_ff_from_one_percent():
    price, diagnostics = calculate_aggressive_entry_price(
        best_bid=100.0,
        best_ask=100.1,
        tick_size=0.1,
        ff_pct=0.01,
        recent_bids=[],
        now_ms=1000,
        book_age_ms=10,
        signal_age_ms=10,
        mode="stale_v2",
    )

    assert diagnostics["offset_ticks"] == 10
    assert diagnostics["ff_pct"] == 0.01
    assert diagnostics["ff_ticks"] == 10
    assert price == 99.0


def test_calculate_aggressive_entry_price_uses_manual_ff_not_live_funding():
    price, diagnostics = calculate_aggressive_entry_price(
        best_bid=100.0,
        best_ask=100.1,
        tick_size=0.1,
        funding_rate=0.025,
        ff_pct=0.008,
        recent_bids=[],
        now_ms=1000,
        book_age_ms=10,
        signal_age_ms=10,
        mode="stale_v2",
    )

    assert diagnostics["offset_ticks"] == 8
    assert diagnostics["ff_pct"] == 0.008
    assert diagnostics["ff_ticks"] == 8
    assert price == 99.2


def test_calculate_aggressive_entry_price_uses_manual_ff_for_live_156bp_case():
    price, diagnostics = calculate_aggressive_entry_price(
        best_bid=0.03401,
        best_ask=0.034017,
        tick_size=0.000001,
        funding_rate=0.0156,
        ff_pct=0.01,
        trade_reference_price=0.03396,
        recent_bids=[],
        now_ms=1000,
        book_age_ms=10,
        signal_age_ms=10,
        mode="stale_v2",
    )

    assert diagnostics["ff_pct"] == 0.01
    assert diagnostics["ff_ticks"] == 340
    assert diagnostics["offset_ticks"] == 340
    assert price == 0.03362


def test_calculate_aggressive_entry_price_has_no_ff_by_default():
    price, diagnostics = calculate_aggressive_entry_price(
        best_bid=100.0,
        best_ask=100.2,
        tick_size=0.1,
        funding_rate=0.025,
        recent_bids=[
            (900, 100.7),
            (1100, 100.4),
            (1300, 100.2),
            (1490, 100.0),
        ],
        now_ms=1500,
        book_age_ms=140,
        signal_age_ms=140,
        mode="trade_v1",
    )

    assert diagnostics["ff_pct"] == 0.0
    assert diagnostics["ff_ticks"] == 0
    assert diagnostics["offset_ticks"] == 4
    assert price == 99.6


def test_calculate_aggressive_entry_price_keeps_existing_offset_without_manual_ff():
    price, diagnostics = calculate_aggressive_entry_price(
        best_bid=100.0,
        best_ask=100.2,
        tick_size=0.1,
        funding_rate=0.009,
        recent_bids=[
            (900, 100.7),
            (1100, 100.4),
            (1300, 100.2),
            (1490, 100.0),
        ],
        now_ms=1500,
        book_age_ms=140,
        signal_age_ms=140,
        mode="trade_v1",
    )

    assert diagnostics["ff_pct"] == 0.0
    assert diagnostics["ff_ticks"] == 0
    assert diagnostics["offset_ticks"] == 4
    assert price == 99.6
