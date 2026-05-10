"""Order entry price calculation strategies."""

from decimal import Decimal, ROUND_CEILING, ROUND_HALF_UP

from storage.models import EntryStrategy


LONG_STALE_WINDOW_SIGNAL_AGE_MS = 300


def round_to_tick(price: float, tick_size: float) -> float:
    """Round a price to the nearest valid tick."""
    if tick_size <= 0:
        return price
    d_price = Decimal(str(price))
    d_tick = Decimal(str(tick_size))
    ticks = (d_price / d_tick).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    rounded = (ticks * d_tick).quantize(d_tick)
    return float(rounded)


def calculate_aggressive_offset_ticks(
    best_bid: float,
    best_ask: float,
    tick_size: float,
    *,
    recent_bids: list[tuple[int, float]] | None = None,
    now_ms: int | None = None,
    book_age_ms: int | None = None,
    signal_age_ms: int | None = None,
    mode: str = "trade_v1",
) -> dict:
    """Adaptive entry cushion in ticks for funding-time short entries."""
    safe_tick = Decimal(str(tick_size)) if tick_size and tick_size > 0 else Decimal("0")
    if safe_tick <= 0:
        return {
            "spread_ticks": 0,
            "move_250_ticks": 0,
            "move_500_ticks": 0,
            "stale_penalty_ticks": 0,
            "offset_ticks": 0,
        }

    spread_delta = max(Decimal(str(best_ask)) - Decimal(str(best_bid)), Decimal("0"))
    spread_ticks = max(
        1,
        int((spread_delta / safe_tick).quantize(Decimal("1"), rounding=ROUND_HALF_UP)),
    )
    reference_now_ms = int(now_ms or 0)
    history = list(recent_bids or [])

    def adverse_move_ticks(window_ms: int) -> int:
        if not history or reference_now_ms <= 0:
            return 0
        window_start = reference_now_ms - window_ms
        window_bids = [bid for ts, bid in history if ts >= window_start]
        if not window_bids:
            return 0
        delta = max(Decimal(str(max(window_bids))) - Decimal(str(best_bid)), Decimal("0"))
        if delta <= 0:
            return 0
        return int((delta / safe_tick).quantize(Decimal("1"), rounding=ROUND_CEILING))

    move_250_ticks = adverse_move_ticks(250)
    move_500_ticks = adverse_move_ticks(500)
    move_1000_ticks = adverse_move_ticks(1000)
    move_15000_ticks = adverse_move_ticks(15000)
    effective_signal_age_ms = signal_age_ms if signal_age_ms is not None else (book_age_ms or 0)
    stale_penalty_ticks = 2 if (effective_signal_age_ms or 0) > 120 else 0

    spread_component_ticks = min(spread_ticks, 4)
    move_500_component_ticks = min(move_500_ticks, 6)
    move_1000_component_ticks = min(move_1000_ticks, 8)
    move_15000_component_ticks = min(move_15000_ticks, 20)
    stale_extra_ticks = 0
    offset_cap = 8

    if mode == "stale_v2":
        spread_component_ticks = min(spread_ticks, 6)
        stale_extra_ticks = min(12, max(0, int((effective_signal_age_ms or 0) / 150)))
        offset_cap = 20
        if (effective_signal_age_ms or 0) <= LONG_STALE_WINDOW_SIGNAL_AGE_MS:
            move_15000_component_ticks = 0

    offset_ticks = max(
        2,
        spread_component_ticks,
        move_250_ticks + 1 if move_250_ticks > 0 else 0,
        move_500_component_ticks,
        stale_penalty_ticks,
        move_1000_component_ticks if mode == "stale_v2" else 0,
        move_15000_component_ticks if mode == "stale_v2" else 0,
        stale_extra_ticks,
    )
    offset_ticks = min(offset_ticks, offset_cap)

    return {
        "mode": mode,
        "spread_ticks": spread_ticks,
        "spread_component_ticks": spread_component_ticks,
        "move_250_ticks": move_250_ticks,
        "move_500_ticks": move_500_ticks,
        "move_500_component_ticks": move_500_component_ticks,
        "move_1000_ticks": move_1000_ticks,
        "move_1000_component_ticks": move_1000_component_ticks,
        "move_15000_ticks": move_15000_ticks,
        "move_15000_component_ticks": move_15000_component_ticks,
        "stale_penalty_ticks": stale_penalty_ticks,
        "stale_extra_ticks": stale_extra_ticks,
        "signal_age_ms": effective_signal_age_ms,
        "offset_ticks": offset_ticks,
    }


def select_trade_reference_price(
    *,
    best_bid: float,
    trade_low_250: float | None = None,
    trade_low_500: float | None = None,
    trade_low_1000: float | None = None,
    trade_low_15000: float | None = None,
    last_trade_price: float | None = None,
    last_trade_age_ms: int | None = None,
    signal_age_ms: int | None = None,
    mode: str = "trade_v1",
) -> float:
    use_long_stale_window = (
        mode == "stale_v2"
        and (signal_age_ms or 0) > LONG_STALE_WINDOW_SIGNAL_AGE_MS
    )
    reference_sources = [
        trade_low_250,
        trade_low_500,
        trade_low_1000 if mode == "stale_v2" else None,
    ]
    if use_long_stale_window:
        reference_sources.append(trade_low_15000)
    if last_trade_price is not None and last_trade_price > 0:
        max_last_trade_age_ms = 15000 if use_long_stale_window else 1000
        if last_trade_age_ms is not None and last_trade_age_ms <= max_last_trade_age_ms:
            reference_sources.append(last_trade_price)
    reference_candidates = [
        float(price) for price in reference_sources if price is not None and price > 0
    ]
    return min([float(best_bid), *reference_candidates])


def calculate_aggressive_entry_price(
    best_bid: float,
    best_ask: float,
    tick_size: float,
    *,
    funding_rate: float | None = None,
    ff_pct: float | None = None,
    trade_reference_price: float | None = None,
    recent_bids: list[tuple[int, float]] | None = None,
    now_ms: int | None = None,
    book_age_ms: int | None = None,
    signal_age_ms: int | None = None,
    mode: str = "trade_v1",
) -> tuple[float, dict]:
    diagnostics = calculate_aggressive_offset_ticks(
        best_bid,
        best_ask,
        tick_size,
        recent_bids=recent_bids,
        now_ms=now_ms,
        book_age_ms=book_age_ms,
        signal_age_ms=signal_age_ms,
        mode=mode,
    )
    offset_ticks = diagnostics["offset_ticks"]
    reference_price = min(
        [
            float(best_bid),
            *([float(trade_reference_price)] if trade_reference_price is not None else []),
        ]
    )
    ff_rate = max(abs(float(ff_pct or 0.0)), 0.0)
    ff_ticks = 0
    if tick_size > 0 and ff_rate > 0 and reference_price > 0:
        ff_ticks = int(
            (
                (Decimal(str(reference_price)) * Decimal(str(ff_rate)))
                / Decimal(str(tick_size))
            ).quantize(Decimal("1"), rounding=ROUND_CEILING)
        )
        offset_ticks = max(offset_ticks, ff_ticks)
    diagnostics["reference_price"] = reference_price
    diagnostics["ff_pct"] = ff_rate
    diagnostics["ff_ticks"] = ff_ticks
    diagnostics["offset_ticks"] = offset_ticks
    raw_price = reference_price - (offset_ticks * tick_size)
    price = round_to_tick(raw_price, tick_size)
    if tick_size > 0:
        price = max(price, tick_size)
    return price, diagnostics


def calculate_entry_price(strategy: EntryStrategy,
                          best_bid: float,
                          best_ask: float,
                          tick_size: float) -> float:
    """Calculate the entry price based on the selected strategy.

    A = Aggressive:    best_bid - adaptive offset, rounded to tick
    B = Best ask:      Passive sell at the ask (queue position but slower fill)
    C = Ask minus tick: One tick inside the ask (slightly more aggressive)
    D = Best bid:      Legacy exact best bid
    """
    match strategy:
        case EntryStrategy.MID_SPREAD:
            price, _ = calculate_aggressive_entry_price(best_bid, best_ask, tick_size)
            return price
        case EntryStrategy.BEST_ASK:
            return best_ask
        case EntryStrategy.ASK_MINUS_TICK:
            return round_to_tick(best_ask - tick_size, tick_size)
        case EntryStrategy.BEST_BID:
            return best_bid
        case _:
            return round_to_tick((best_bid + best_ask) / 2, tick_size)


def calculate_close_price(entry_price: float, funding_rate: float,
                          tick_size: float) -> float:
    """Calculate the target close price.

    close_price = entry_price × (1 − funding_rate)
    e.g., entry=100, funding=0.005 → close=99.50
    """
    raw = entry_price * (1 - funding_rate)
    return round_to_tick(raw, tick_size)
