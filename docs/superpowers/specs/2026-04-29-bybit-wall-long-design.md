# Bybit Wall Long Strategy Design

Date: 2026-04-29

## Goal

Add a separate Bybit-only funding-time strategy, tentatively named `W`, for long entries from a lower bid wall after the T0 flush.

The strategy is designed for the recurring pattern observed around funding events:

- bid liquidity is removed below price shortly before T0;
- price flushes down at T0;
- large bid and ask liquidity clusters appear around the post-flush price;
- the lower bid wall can create a short-lived long entry opportunity;
- profitable positions should not be closed only because a short fixed timer expired.

This strategy is distinct from the current `A` short-entry funding strategy and from Binance `L` / `L1` Liquidity Catch.

## Scope

`W` is Bybit-only in the first version.

The first version should trade in live mode with small user-configured notional and detailed event logging. It does not need a separate shadow-only recorder first.

The strategy should be configurable from the Trading UI and persisted in normal trade history.

## Market Data

The existing Bybit adapter currently subscribes to `orderbook.1`, which only provides top-of-book. `W` requires visible depth and must use Bybit `orderbook.50`.

Required streams:

- Bybit public `orderbook.50.{symbol}` for L2 walls;
- Bybit public trades for flow and SDK input;
- private/user/trade channels for order placement and fill tracking.

Market data should start at `T0 - 20s`.

## Liquidity Baseline

From `T0 - 10s` to `T0`, calculate the normal bid liquidity for the symbol.

Baseline:

- use bid levels from `0%` to `1%` below mid;
- calculate average bid level size or equivalent average clustered bid liquidity;
- keep the logic simple and deterministic.

Lower wall qualification:

- lower bid wall must be at least `2.5x` the baseline;
- first version may use a simple clustered wall detector over adjacent price levels;
- log the baseline, wall size, wall ratio, wall price range, and wall lifetime.

## Entry Window

Entry is allowed only from `T0` to `T0 + 250ms`.

Conditions:

- price has flushed down from the pre-T0 reference;
- a qualified lower bid wall exists;
- entry price is close enough to the lower wall;
- stop distance is not greater than the real funding percentage;
- strategy has not already attempted entry for this T0 event.

Do not add an upper-wall R/R filter in v1. It is unnecessary complexity for the first implementation.

## Entry Order

Use a marketable limit order, preferably IOC.

Do not use a pure market order by default.

Entry price:

```text
entry_limit = min(best_ask + aggression_offset, max_allowed_entry_price)
```

Where:

- `aggression_offset` is a small number of ticks or basis points;
- `max_allowed_entry_price` is derived from lower wall price plus maximum allowed entry distance;
- if the price has already rebounded too far from the lower wall, skip the trade.

If IOC is unavailable in the adapter, add Bybit limit order support for configurable `timeInForce`, then use `IOC` for `W`.

Do not chase with repeated entry orders in v1. If the first entry attempt misses, skip.

If partially filled, manage only the filled quantity.

## Stop And Risk

The stop is behind the lower wall.

Maximum stop distance must not exceed the real funding percentage entered for the task.

Example:

- funding is `0.8%`;
- the planned stop cannot be farther than `0.8%` from entry.

If the calculated structural stop is wider than this limit, either clamp the stop or skip entry. The safer v1 behavior is to skip entry and log the reason.

## Position Management

There are three time concepts:

- `entry_window_timeout`: `T0 + 250ms`;
- `danger_window`: first `2s` after T0;
- `position_timeout`: `15s`.

Do not force-close a profitable position just because the danger window ended.

If the position is in profit, continue managing it using structure and SDK/flow signals.

Exit conditions:

- hard stop behind lower wall;
- lower wall disappears and SDK/flow confirms aggressive downside continuation;
- SDK/flow indicates long thesis is invalidated;
- optional profit lock / trailing logic after the position moves favorably;
- `position_timeout = 15s` for stale or unresolved positions.

The timeout should prevent hanging positions, not cut healthy profit reflexively.

## SDK Modes

Expose SDK behavior in UI for strategy `W`.

Modes:

- `Off`: SDK is not used.
- `Log only`: SDK metrics and signals are logged but do not affect trading decisions.
- `Guard`: SDK can block entry or accelerate exit when combined with wall/flow conditions.

Default mode: `Log only`.

SDK should not be the primary entry signal in v1. The primary signal is the lower L2 bid wall. SDK is used as confirmation and risk management.

## SDK Inputs

The AdaptiveAnalyticsSDK requires:

- `TradeTick(symbol, price, quantity, is_buyer_maker, timestamp)`;
- `BookSnapshot(symbol, best_bid, best_ask, bid_vol, ask_vol, timestamp)`;
- `Outcome(signal_id, pnl, mfe, mae, fees, slippage, holding_time_ms)` after a trade.

Bybit public trade callbacks must include trade quantity. The current adapter passes side, price, and timestamp, but should also pass quantity.

Bybit side mapping:

- Bybit `Buy` means buyer aggressor, so SDK `is_buyer_maker = False`;
- Bybit `Sell` means seller aggressor, so SDK `is_buyer_maker = True`.

Recommended first config direction:

- shorter flow window than the SDK default, likely `200ms` to `500ms`;
- extrema window around `1000ms` to `3000ms`;
- calibrated VPIN thresholds after observing logs.

## SDK Use In W

Entry support:

- lower wall exists;
- sell flow is weakening or `SELL_EXHAUSTION` appears;
- VPIN is not high enough to mark the market as toxic.

Exit support:

- lower wall disappeared;
- sell flow remains strong or increases;
- VPIN is high or rising;
- no `SELL_EXHAUSTION` support remains;
- `BUY_EXHAUSTION` appears after rebound.

SDK decisions should be logged with:

- `sdk_mode`;
- `vpin`;
- `z_sell`;
- `z_buy`;
- `obi`;
- latest signal type;
- signal confidence;
- action reason.

## Logging

The first live version must log enough detail to diagnose every trade.

Log at minimum:

- configured T0;
- exchange timestamp and local timing deltas;
- best bid/ask around entry;
- baseline bid liquidity;
- lower wall price range;
- lower wall size;
- wall ratio versus baseline;
- wall lifetime;
- entry window timing;
- entry order price, quantity, time-in-force, submit RTT, ack time, fill status;
- stop price and stop distance;
- SDK mode and metrics;
- exit reason;
- final PnL, fees, funding, holding time.

These logs should be available in the existing UI log stream and persisted enough to review after the event.

## UI

Add a new strategy option:

- `W` or `Wall Long`;
- Bybit-only.

Controls:

- notional;
- leverage;
- funding percentage;
- SDK mode: `Off`, `Log only`, `Guard`;
- minimum wall ratio, default `2.5`;
- entry window ms, default `250`;
- danger window seconds, default `2`;
- position timeout seconds, default `15`;
- max stop distance source: funding percentage;
- entry aggression ticks or bps.

Keep controls compact. The defaults should make the first live-minimum tests possible without tuning many fields.

## Backend Components

Add focused components rather than putting all logic into `main.py`:

- Bybit depth-50 subscription support in the exchange adapter.
- A wall detector for baseline and lower-wall detection.
- A `W` strategy executor or service.
- Optional SDK feed adapter for Bybit trades and top-of-book.
- Trade/task payload handling in WebSocket trading handler.

The executor should follow the existing TaskManager pattern:

- create task;
- validate Bybit-only;
- warm channels;
- run state machine;
- save `TradeRecord`;
- stream status/log updates.

## State Machine

Suggested states:

1. `PREWARM`
2. `BASELINE`
3. `ARMED`
4. `ENTRY_WINDOW`
5. `ENTERING`
6. `IN_POSITION`
7. `MANAGING`
8. `CLOSING`
9. `DONE`
10. `ERROR`

State names can reuse existing `TaskState` where practical, but logs should make the `W` phases clear.

## Testing

Add tests for:

- Bybit `orderbook.50` subscription message;
- Bybit public trade callback includes quantity;
- side-to-`is_buyer_maker` mapping;
- wall detector baseline and `2.5x` qualification;
- entry skip when stop distance exceeds funding percentage;
- entry skip after `T0 + 250ms`;
- marketable IOC limit payload;
- SDK mode behavior: `Off`, `Log only`, `Guard`;
- management does not force-close profitable positions at `2s`;
- position timeout closes stale positions at `15s`.

## Non-Goals

Do not implement full replay/backtest infrastructure in v1.

Do not add upper-wall R/R filtering in v1.

Do not let SDK trade independently in v1.

Do not support Binance for `W` in v1.

Do not repeatedly chase missed entries in v1.
