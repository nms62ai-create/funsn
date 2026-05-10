from backend.core.spread_metrics import (
    calculate_executable_spread_long_binance_short_bybit_pct,
    calculate_executable_spread_long_bybit_short_binance_pct,
    calculate_raw_spread,
)


def test_calculate_raw_spread_uses_midpoint_symmetric_formula():
    absolute_value, percent_value = calculate_raw_spread(65000.0, 65420.0)

    assert absolute_value == 420.0
    assert round(percent_value, 6) == round((420.0 / ((65000.0 + 65420.0) / 2.0)) * 100.0, 6)


def test_calculate_executable_spread_for_both_directions():
    lb_sb = calculate_executable_spread_long_binance_short_bybit_pct(
        buy_ask=65005.0,
        sell_bid=65415.0,
    )
    lby_sbn = calculate_executable_spread_long_bybit_short_binance_pct(
        buy_ask=65425.0,
        sell_bid=64995.0,
    )

    assert round(lb_sb, 6) == round(((65415.0 - 65005.0) / ((65415.0 + 65005.0) / 2.0)) * 100.0, 6)
    assert round(lby_sbn, 6) == round(((64995.0 - 65425.0) / ((64995.0 + 65425.0) / 2.0)) * 100.0, 6)
