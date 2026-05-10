# Spread Scanner Live WS Phase 2 Design

## Summary

Phase 2 spread trading should not begin with a universe-wide real-time feed. The first live market-data contour must be deliberately narrow:

- only for the symbol currently selected in the left `Spread Scanner` list;
- only after the user explicitly presses `Connect WS`;
- using public `best bid/ask` and `public trades` from both `Binance` and `Bybit`;
- with backend-side normalization and throttled UI updates at `5 Hz`.

The purpose of this contour is not to replace historical charting or the lightweight scanner. It is to add a real-time execution-aware tail for the currently selected spread opportunity and to prepare the right-hand trade dock for later spread execution.

## Goals

- Connect market-data `WS` only for the currently selected symbol.
- Do not start any market-data `WS` on server startup.
- Do not subscribe to the entire common universe.
- Feed the chart and trade dock with real-time execution-aware spread values.
- Base the live trading spread on executable `bid/ask` pricing, not `last`.
- Keep browser updates smooth via backend throttling at approximately `5 updates/sec`.

## Non-Goals

- No multi-symbol live `WS` shortlist yet.
- No spread execution logic yet.
- No private spread-execution account bridge yet.
- No replacement of current historical backfill or polling-based scanner overview.
- No raw tick flood to the browser.

## Why WS Is Needed

The current scanner overview works on a lightweight cadence. That is acceptable for discovery, but not for phase 2 trading UX. Once a symbol is selected for possible spread execution, the user needs to see the spread evolve in near real time.

For this use case, the correct live quantity is not `raw spread by last price`. It is the executable spread implied by the current best available quotes:

- for `SELL_SPREAD`:
  - `Long Binance / Short Bybit`
  - buy on `Binance ask`
  - sell on `Bybit bid`

- for `BUY_SPREAD`:
  - `Long Bybit / Short Binance`
  - buy on `Bybit ask`
  - sell on `Binance bid`

This means the live graph should reflect the spread actually available for immediate execution rather than a cosmetically attractive but less actionable last-price difference.

## Scope of the First Live Contour

### Symbol Scope

Only one symbol at a time:
- the symbol currently selected in the left opportunities list.

When the user selects another symbol:
- existing spread `WS` subscriptions for the previous symbol should be disconnected or replaced;
- the new symbol becomes the active live symbol;
- the chart and trade dock should rebind to the new live stream.

### Activation Model

`Connect WS` becomes the explicit switch for live market-data mode.

Behavior:
- before connection: chart uses historical/backfill data and overview polling only;
- after connection: live tail updates begin for the selected symbol;
- after disconnect: live tail stops and chart remains on the historical basis.

This keeps resource usage intentional and avoids hidden background streams.

## Data Sources

For each selected symbol and each exchange:
- best bid/ask stream
- public trades stream

No private `WS` is required in this first slice.

The public trades stream is included because:
- it helps confirm activity and freshness;
- it gives a better sense of whether quote changes are backed by actual prints;
- it can later support microstructure logic without changing the basic live bridge.

## Live State Model

Backend must maintain an in-memory live spread state for the selected symbol with at least:

- `canonical_symbol`
- `binance_bid`
- `binance_ask`
- `bybit_bid`
- `bybit_ask`
- `binance_last_trade_price`
- `bybit_last_trade_price`
- `binance_quote_ts`
- `bybit_quote_ts`
- `binance_trade_ts`
- `bybit_trade_ts`
- `raw_spread_pct`
- `exec_sell_spread_pct`
- `exec_buy_spread_pct`
- `best_executable_spread_pct`
- `trade_action`
- `is_valid`
- `stale_reason` if invalid

## Live Spread Formulas

### Raw Spread

`raw_spread = Bybit last - Binance last`

This remains useful as a secondary analytical signal, but it is no longer the primary live trading signal.

### Executable Sell Spread

Used when `Bybit` is richer than `Binance` and the expected convergence trade is:

`SELL_SPREAD = Long Binance / Short Bybit`

Formula:

`exec_sell_spread_pct = (bybit_bid - binance_ask) / binance_ask * 100`

### Executable Buy Spread

Used when `Bybit` is cheaper than `Binance` and the expected convergence trade is:

`BUY_SPREAD = Long Bybit / Short Binance`

Formula:

`exec_buy_spread_pct = (binance_bid - bybit_ask) / bybit_ask * 100`

### Best Executable Spread

The live trading graph should use a signed best executable spread:

- if `exec_sell_spread_pct >= exec_buy_spread_pct` and is the active better edge:
  - `best_executable_spread_pct = +exec_sell_spread_pct`
  - `trade_action = SELL_SPREAD`

- if `exec_buy_spread_pct > exec_sell_spread_pct`:
  - `best_executable_spread_pct = -exec_buy_spread_pct`
  - `trade_action = BUY_SPREAD`

This preserves the same semantic model already adopted for the overview list:
- positive = sell spread
- negative = buy spread

## Freshness and Stale Handling

Each exchange side should be considered stale if it has not produced a relevant update for more than:

`1000 ms`

If either side is stale:
- live spread should be marked invalid;
- chart live tail should pause updates for the execution-aware line or emit a gap/null;
- trade dock should clearly show that live spread is not currently trustworthy.

The `1000 ms` threshold is intentionally conservative for the first slice and can be tuned later.

## Update Rate and Browser Throttling

Incoming exchange `WS` traffic can be much faster than what the UI should render.

The backend must therefore:
- accept raw market events at source speed;
- update internal live state on every relevant quote/trade event;
- emit normalized UI updates at approximately `5 Hz`.

This means:
- the browser sees a smooth live chart;
- the server retains higher-fidelity market state than what is painted;
- the UI avoids jitter and unnecessary rerender pressure.

## Reconnect Behavior

Reconnect is required for this live contour. It must not be treated as an optional polish item.

### Exchange-Level Reconnect

If either exchange public `WS` connection drops:
- the bridge must automatically reconnect with bounded backoff;
- after reconnect it must resubscribe to the currently selected symbol;
- orphaned callbacks or stale stream state from the previous socket must not survive.

Recommended backoff progression:
- `0.5s`
- `1s`
- `2s`
- `5s` max cap

### User Intent and Reconnect

Reconnect behavior must respect the user's intent:

- if `Connect WS` is active and the connection drops unexpectedly:
  - auto-reconnect should continue trying;

- if the user explicitly presses `Disconnect WS`:
  - reconnect attempts must stop immediately;
  - the bridge must remain offline until the user reconnects manually.

### State During Reconnect

During reconnect:
- live spread must be marked invalid;
- the trade dock should show `Reconnecting`;
- the chart must not draw a fake continuous executable-spread tail from stale values.

After reconnect:
- the bridge must wait for fresh quote state from both exchanges;
- only once both sides are fresh again should live spread be published as valid;
- the trade dock may then return to `Connected`.

### Connection States

The live bridge should expose explicit states such as:
- `Disconnected`
- `Connecting`
- `Connected`
- `Reconnecting`
- `Stale`

These states are useful both for the right-hand trade dock and for debugging runtime behavior.

## Chart Integration

### Historical Base

The existing historical chart stack remains:
- cache
- backfill
- resolution/range controls
- existing derived series

### Live Tail

After `Connect WS`:
- the right edge of the chart should receive real-time updates;
- the primary live layer becomes `best_executable_spread_pct`;
- `raw spread` remains available as a secondary analytical overlay.

This means the chart becomes dual-purpose:
- historical analysis from stored candles;
- live execution-aware tail from `WS`.

### Viewport Behavior

If the chart is in `Live` mode:
- live updates extend or revise the right edge.

If the user has manually moved away from the right edge:
- live updates should not snap the viewport back;
- the chart remains paused on the chosen historical window.

## Trade Dock Integration

The right-hand trade dock should consume the selected-symbol live state to display:
- current best executable spread
- current direction (`BUY_SPREAD` or `SELL_SPREAD`)
- `WS` connection state
- stale/valid state

The existing `КУПИТЬ СПРЕД` and `ПРОДАТЬ СПРЕД` buttons are not wired to execution yet, but the live state must prepare that path cleanly.

## Backend Architecture

Add a focused live spread bridge rather than pushing this logic into the historical chart service.

Suggested contour:

- spread `WS` coordinator
- per-exchange selected-symbol stream handlers
- live state aggregator
- throttled UI publisher

This should remain separate from:
- the lightweight scanner overview polling contour
- the historical chart backfill/cache contour

## WebSocket Contract

The frontend/backend app `WS` should gain a dedicated command family for the spread live bridge:

- `connect_spread_ws`
- `disconnect_spread_ws`
- `spread_live_state`
- optionally `spread_live_status`

Inputs:
- selected `canonical_symbol`

Outputs:
- current live normalized state
- validity/staleness metadata
- throttled chart-tail payloads

## Acceptance Criteria

- No spread market-data `WS` starts on server startup.
- No spread market-data `WS` starts just by opening the tab.
- `Connect WS` subscribes only for the selected symbol.
- Live chart updates occur at roughly `5 Hz`.
- Primary live spread line uses executable `bid/ask` pricing rather than `last`.
- Positive live values correspond to `SELL_SPREAD`.
- Negative live values correspond to `BUY_SPREAD`.
- If one side goes stale beyond `1000 ms`, the live spread is marked invalid.
- Disconnecting `WS` cleanly stops the live bridge.
- Unexpected socket drops trigger auto-reconnect while `Connect WS` remains enabled.
- Explicit `Disconnect WS` stops reconnect attempts.
- Live spread does not become valid again after reconnect until both exchanges provide fresh quote state.

## Risks

- Quote update cadence may differ significantly between the two exchanges, so stale detection must be explicit.
- Public-trade and quote ordering can vary, so live state must not assume perfect interleaving.
- If the selected symbol changes rapidly, the connection manager must avoid leaked subscriptions or stale callbacks.
