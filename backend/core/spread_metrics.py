"""Spread metric helpers."""


def _midpoint(left: float, right: float) -> float:
    return (float(left) + float(right)) / 2.0


def _symmetric_percent(sell_price: float, buy_price: float) -> float:
    mid = _midpoint(sell_price, buy_price)
    if mid == 0:
        return 0.0
    return ((float(sell_price) - float(buy_price)) / mid) * 100.0


def calculate_raw_spread(binance_last: float, bybit_last: float) -> tuple[float, float]:
    absolute_value = float(bybit_last) - float(binance_last)
    return absolute_value, _symmetric_percent(bybit_last, binance_last)


def calculate_executable_spread_long_binance_short_bybit_pct(buy_ask: float, sell_bid: float) -> float:
    return _symmetric_percent(sell_bid, buy_ask)


def calculate_executable_spread_long_bybit_short_binance_pct(buy_ask: float, sell_bid: float) -> float:
    return _symmetric_percent(sell_bid, buy_ask)
