# Spread Scanner Bidirectional Overview Design

## Summary

`Spread Scanner` phase 1 was originally built as a one-sided monitor around `Long Binance / Short Bybit`. That is no longer sufficient for phase 2 trading UX.

The scanner overview must become direction-aware while still remaining visually simple:
- one row per symbol;
- one signed spread value per row;
- positive values shown in green;
- negative values shown in red.

The sign should express the actionable spread direction:
- positive spread means `Bybit > Binance` and corresponds to `SELL_SPREAD = Long Binance / Short Bybit`;
- negative spread means `Bybit < Binance` and corresponds to `BUY_SPREAD = Long Bybit / Short Binance`.

The scanner should therefore stop behaving like a hard-coded `LB/SB` monitor and instead become a bidirectional executable spread monitor with a normalized overview contract.

## Goals

- Rename `Qualified` UI language to `Устойчивый спред`.
- Make overview and qualification logic direction-aware.
- Show all current live opportunities above threshold in both directions.
- Preserve a single-row-per-symbol overview.
- Keep chart and details analytics intact.
- Add normalized backend fields so phase 2 trade controls can rely on them directly.

## Non-Goals

- No spread execution implementation yet.
- No change to chart math or historical backfill.
- No duplicate overview rows per symbol.
- No separate two-column directional overview.

## Trading Semantics

The project should use one canonical spread interpretation for the overview list:

`spread = Bybit - Binance`

This yields the following trading semantics:

- if spread is positive:
  - `Bybit` is richer than `Binance`;
  - actionable direction is `SELL_SPREAD`;
  - execution legs are `Long Binance / Short Bybit`.

- if spread is negative:
  - `Bybit` is cheaper than `Binance`;
  - actionable direction is `BUY_SPREAD`;
  - execution legs are `Long Bybit / Short Binance`.

The overview should not expose both directions as separate rows because a single market state cannot simultaneously represent both actionable opportunities in a meaningful way.

## Overview Model

### Existing Problem

Current overview logic is effectively one-sided:
- it qualifies and sorts by `exec_long_binance_short_bybit_pct`;
- it labels rows as `Qualified` or `Tracking`;
- the row metric is always rendered as a positive green number.

This hides the reverse opportunity entirely even though the backend already computes both executable directions.

### New Overview Contract

Each symbol row must represent the best executable direction for the latest snapshot.

Normalized fields:
- `display_spread_pct`
- `display_abs_spread_pct`
- `trade_action`
- `spread_direction`
- `is_positive_direction`

Expected meaning:

- `display_spread_pct`
  - signed number shown in the overview row;
  - positive for `SELL_SPREAD`;
  - negative for `BUY_SPREAD`.

- `display_abs_spread_pct`
  - absolute magnitude used for threshold comparisons and optional sorting.

- `trade_action`
  - `SELL_SPREAD` for `Long Binance / Short Bybit`
  - `BUY_SPREAD` for `Long Bybit / Short Binance`

- `spread_direction`
  - human-stable backend direction identifier:
    - `LONG_BINANCE_SHORT_BYBIT`
    - `LONG_BYBIT_SHORT_BINANCE`

- `is_positive_direction`
  - convenience flag for UI coloring and sign semantics.

The existing raw and executable fields should remain in the payload:
- `raw_spread_pct`
- `exec_long_binance_short_bybit_pct`
- `exec_long_bybit_short_binance_pct`

These remain necessary for details, charts, and future execution logic.

## Threshold and Qualification Logic

### Live List

`Live` should show every symbol where:

`abs(best executable spread) >= threshold`

The best executable spread is determined as follows:
- if `exec_long_binance_short_bybit_pct >= threshold`, choose positive direction;
- else if `exec_long_bybit_short_binance_pct >= threshold`, choose negative direction;
- otherwise the symbol is not shown in live overview.

Because the list only shows threshold-qualified live candidates, a row should never appear with a weak opposite-side sign that does not pass threshold.

### Stable Spread

The existing `Qualified` concept should be renamed to `Устойчивый спред`.

Its meaning remains the same:
- the opportunity stayed above threshold long enough to be treated as stable rather than transient noise.

However, qualification must now be evaluated against the active best direction rather than only `LB/SB`.

That means signal tracking must no longer use one hard-coded event key per symbol. It must track direction-specific signal state and select the currently relevant active direction when building overview output.

## Backend Changes

## SpreadMonitor

`SpreadMonitor` should stop using a single class-level direction constant for overview logic.

Instead, on each snapshot:
- compute both executable directions;
- derive the current best actionable direction;
- update tracker state for both directional keys, or otherwise maintain enough state to support direction-aware qualification cleanly;
- build overview rows from the best active direction per symbol.

The event key format should remain direction-specific:
- `(canonical_symbol, spread_type, LONG_BINANCE_SHORT_BYBIT)`
- `(canonical_symbol, spread_type, LONG_BYBIT_SHORT_BINANCE)`

This preserves future compatibility for phase 2 trade state and analytics.

### Overview Sorting

Overview rows should sort by `display_abs_spread_pct` descending.

This ensures that:
- `+3.4%` outranks `-1.2%`
- `-2.9%` outranks `+0.8%`

The sign remains purely directional; the magnitude drives list importance.

## Frontend Changes

### View Toggle Labels

Rename:
- `Qualified` -> `Устойчивый спред`

`Live` remains `Live` unless later localized more broadly.

### Overview Rows

Each row should continue to display:
- symbol
- signed spread percentage
- age / duration
- status label

But the spread metric must now:
- render positive values in green;
- render negative values in red;
- use `display_spread_pct` instead of always using `exec_long_binance_short_bybit_pct`.

Status labels should become:
- `Устойчивый спред` for qualified rows;
- `Tracking` for live but not yet stable rows.

### Trade Dock Integration

Selecting a row should continue to pin the symbol into the right-hand trade dock.

The trade dock will later use `trade_action` as the default directional context for:
- `КУПИТЬ СПРЕД`
- `ПРОДАТЬ СПРЕД`

This spec does not yet wire execution, but the normalized overview contract must make that straightforward.

## Details and Chart Behavior

No data should be removed from details or chart payloads.

The following stay unchanged:
- details cards for current raw spread and both executable directions;
- both executable spread lines on the chart;
- raw spread and z-score analytics;
- backfill and chart range behavior.

The only semantic change is that overview selection and qualification become bidirectional.

## Acceptance Criteria

- `Spread Scanner` no longer behaves as a one-direction-only scanner.
- `Live` shows symbols with actionable spreads in either direction.
- Overview rows are one per symbol.
- Positive rows are green and correspond to `SELL_SPREAD`.
- Negative rows are red and correspond to `BUY_SPREAD`.
- `Qualified` label is replaced with `Устойчивый спред`.
- Stable-spread qualification works for both directions.
- Existing chart and details views continue to function without losing both executable metrics.

## Risks

- Direction switching near zero can create row churn if the market oscillates around parity.
- Tracker state may need careful handling when active direction flips quickly so that qualification does not leak from one direction into the other.
- Existing tests likely assume one-sided positive sorting and will need to be rewritten around signed overview semantics.
