# L1 Liquidity Catch Design

Date: 2026-04-28

## Goal

Add `L1` as a simplified Liquidity Catch strategy.

`L1` must be visibly distinct from existing `L` in UI, Telegram task creation, active task payloads, logs, history, and tests. It should reuse the proven Liquidity Catch execution pipeline where possible, but with a fixed simple profile and a shorter post-blackout management window.

Existing `L` behavior must remain unchanged.

## Strategy Model

Add a new entry strategy:

- `L` keeps the current full Liquidity Catch behavior.
- `L1` becomes a new simple Liquidity Catch strategy value.

Both `L` and `L1` are Binance-only.

`L1` should be persisted and displayed as `L1`, not normalized to `L`.

## L1 Defaults

`L1` uses these fixed defaults:

- `lc_ladder_count = 3`
- `lc_ladder_weights = [0.2, 0.3, 0.5]`
- `lc_placement_offset_ms = 100`
- `lc_stop_loss_pct = 0.01`
- `lc_take_profit_factor = 0.8`
- `lc_zone_width_pct = 0.8`
- `lc_blackout_s = 1.0`
- `lc_history_source = "all"`
- `lc_heatmap_threshold = 8.0`
- `lc_management_timeout_s = 3.0`

`L1` does not use trailing/profit-protection logic. `lc_profit_activation` and `lc_profit_lock` are ignored for `L1`.

`lc_test_mode` is available only from UI. Telegram-created `L1` tasks are always live mode.

## Funding Input

For UI and Telegram, the user enters the current funding percentage.

Examples:

- `0.8` means `0.8%`, stored as `funding_rate = 0.008`
- `2` means `2%`, stored as `funding_rate = 0.02`

The funding rate is used in the existing Liquidity Catch zone formula:

```text
drop_pct = funding_rate * median_drop_multiple
zone_top = reference_price * (1 - drop_pct)
zone_bottom = reference_price * (1 - (drop_pct + funding_rate * lc_zone_width_pct))
```

For `L1`, `lc_zone_width_pct` is fixed at `0.8`.

## UI

Add a new `L1` strategy button next to existing `A`, `B`, `C`, `D`, and `L`.

When `L` is selected, keep the current full Liquidity Catch panel.

When `L1` is selected, show a simplified panel with:

- test mode toggle
- test drop multiple
- placement offset ms
- existing LC analysis/status block

Hide all other LC controls for `L1` and send fixed defaults instead.

The common task fields remain unchanged:

- exchange
- symbol
- T0
- budget/quantity
- funding percentage
- leverage

## Telegram

Support this live-mode command:

```text
/task binance BTCUSDT 23:59 100 0.8 L1 10
```

Fields:

- `binance` is required for `L1`
- `BTCUSDT` is the symbol
- `23:59` is T0 UTC
- `100` is budget in USDT
- `0.8` is current funding percentage
- `L1` is the strategy
- `10` is leverage

`L1` does not accept the old optional `FF_%` argument. If a ninth argument is supplied for `L1`, the bot should reply with a format hint and must not create a task.

Telegram `L1` uses all fixed defaults listed above and `lc_test_mode = false`.

## Executor Behavior

Route both `L` and `L1` to `LiquidityCatchExecutor`.

The shared phases stay the same:

1. historical analysis
2. warmup
3. qualification
4. ladder placement
5. blackout
6. reconciliation
7. cleanup

`L1` changes the management phase:

- after blackout and reconciliation, manage for at most `3` seconds
- close immediately if TP is hit
- close immediately if SL is hit
- otherwise close by market after the 3 second window
- do not activate trailing or profit-lock behavior

TP keeps the current formula:

```text
drop_pct = funding_rate * median_drop_multiple
rebound_pct = drop_pct * median_rebound_ratio
tp_pct = rebound_pct * lc_take_profit_factor
tp_price = entry_price * (1 + tp_pct)
```

For `L1`, `lc_take_profit_factor = 0.8`.

## Tests

Add or update tests for:

- `EntryStrategy` accepts `L1`
- `TaskManager` routes `L1` to `LiquidityCatchExecutor`
- `L1` is Binance-only
- frontend contains the `L1` strategy option
- frontend sends `L1` defaults and only exposes the simplified controls
- Telegram `/task ... L1 ...` creates a Binance `L1` task with fixed defaults
- Telegram rejects non-Binance `L1`
- Telegram rejects an extra ninth argument for `L1`
- `LiquidityCatchExecutor` uses 3 second simple management for `L1`
- existing `L` tests remain unchanged and passing

## Non-Goals

- No separate Telegram test-mode command for `L1` in this change.
- No change to strategies `A`, `B`, `C`, `D`.
- No change to full `L` behavior.
- No change to funding monitor or alert thresholds.
