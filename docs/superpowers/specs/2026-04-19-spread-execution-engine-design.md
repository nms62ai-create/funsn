# Spread Execution Engine Design

## Goal

Add a manual spread execution contour that lets the user open a symmetric two-leg spread position from the Spread tab, track real-time PnL in a dedicated position card, close both legs from the same UI, and persist a complete spread trade history including fees and realized PnL.

## Scope

Initial runtime scope:

- manual trading only
- symmetric two-leg execution owned by the backend
- limit entry on both legs
- market close on both legs
- real-time active-position card
- persisted history with open/close fees and net PnL
- Binance + Bybit enabled first

Architecture scope:

- execution model must be exchange-pair-extensible
- spread scanner and spread execution remain separate contours

Out of scope for this iteration:

- auto-entry from scanner signals
- multi-position netting
- advanced retry ladders or smart repricing
- portfolio-level risk engine

## Architecture

Spread execution is a new contour beside scanner analytics.

Main units:

- `SpreadExecutionService`
  Accepts open/close commands, validates payload, resolves exchange adapters, creates position state, and orchestrates execution lifecycle.
- `SpreadPositionTracker`
  Holds active positions in memory and emits UI-ready snapshots with live mark prices, fees, and PnL.
- `SpreadRepository`
  Persists positions, legs, fills, and history summaries.
- `spread_execution` WS handlers/contracts
  Provide transport-level commands and push updates to the frontend.
- frontend spread execution module
  Owns open-form state, active-position card, close action, and history list without embedding the logic in the scanner shell.

## Data Model

### Spread Position

One spread trade is one aggregate with exactly two legs.

Core fields:

- `id`
- `canonical_symbol`
- `direction`
- `status`
- `opened_at`
- `closed_at`
- `entry_notional_usdt`
- `entry_spread_pct`
- `realized_pnl`
- `total_fees`
- `net_pnl`

### Spread Legs

Each position has:

- one `LONG` leg
- one `SHORT` leg

Each leg stores:

- exchange
- symbol
- side
- leverage
- target quantity
- entry limit price
- entry order id
- entry filled quantity
- entry average price
- close order id
- close filled quantity
- close average price
- realized pnl contribution
- fee totals
- status

### Active Snapshot

The UI consumes one live snapshot containing:

- position metadata
- both leg summaries
- current mark prices
- gross unrealized pnl
- realized pnl
- fee totals
- net pnl
- stale flags
- close availability

## Lifecycle

### Open

1. User selects a spread and fills entry parameters in the Spread tab.
2. Frontend sends one `open_spread_position` request.
3. Backend validates symbols, exchanges, credentials, leverage, quantities, and limit prices.
4. Backend places both limit orders.
5. Backend tracks fills/order status until both legs open or the position enters an error state.
6. Active position snapshot starts streaming to the UI.

### Track

While the position is active:

- backend computes live leg marks from exchange mark price polling
- tracker aggregates unrealized gross PnL, realized PnL, and fees
- UI updates the dedicated position card

### Close

1. User clicks close on the active spread position card.
2. Backend sends market close orders for both legs.
3. Backend reconciles close fills and income history.
4. Backend persists final history record and removes the position from the active set.

## Transport

New request commands:

- `open_spread_position`
- `close_spread_position`
- `get_active_spread_positions`
- `get_spread_position_history`

New response or broadcast events:

- `spread_position_opened`
- `spread_position_update`
- `spread_position_closed`
- `spread_position_error`
- `active_spread_positions`
- `spread_position_history`

## Frontend Integration

The Spread tab keeps current analytics behavior and gains a separate execution submodule.

The new execution UI contains:

- entry controls for symmetric long/short spread opening
- one active-position card
- close button on the active-position card
- execution log area
- spread execution history section

The scanner overview and live bridge remain the market-context layer and do not own position lifecycle.

## Error Handling

The first implementation must explicitly handle:

- missing API keys on either exchange
- invalid symbol mapping for chosen exchange pair
- one leg placed while the other leg fails
- one leg partially filled
- close failure on one leg
- stale mark data during PnL display

The backend should surface these as explicit position states instead of hiding them behind generic transport errors.

## Testing Strategy

Tests are contracts for this feature.

Required coverage:

- storage persistence for positions, legs, fills, and history
- execution service open/close happy path
- partial/open-failure edge cases
- snapshot PnL calculation
- WS integration for new commands and events
- frontend source-contract coverage for new Spread tab controls and active-position/history rendering

## Constraints

- Do not merge spread execution into funding or LC abstractions.
- Do not make scanner state the source of truth for active positions.
- Keep exchange-pair support extensible even if only Binance + Bybit are enabled now.
