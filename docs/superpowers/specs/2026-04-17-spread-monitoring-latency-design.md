# Spread Monitoring Latency Design

## Summary

The current `Spread Scanner` stack is correct semantically, but too slow for the next manual spread-trading phase.

The latency problem is not limited to one component. It spans the full path from market discovery to live symbol activation:

- `SpreadMonitor` discovers opportunities too slowly because it is still poll-based with a default `10s` cadence;
- the frontend selection flow starts `details/chart` requests before it starts the selected-symbol live feed;
- `SpreadLiveBridge` treats each newly selected symbol as a cold start and reconnects from scratch;
- the system has no concept of a warm shortlist that keeps the most relevant candidates close to execution-ready state.

The recommended direction is a two-step latency reduction plan:

1. reduce end-to-end latency without a large architectural rewrite;
2. add a backend-managed warm shortlist so manual trading no longer starts from a cold symbol.

This design keeps the existing scanner semantics:

- polling-based overview remains the source of discovery;
- selected-symbol live `WS` remains explicit and user-driven;
- no automatic spread execution is introduced in this phase.

## Goals

- Reduce time-to-visibility for new spread opportunities.
- Reduce time-to-live-feed after selecting a symbol manually.
- Preserve current spread semantics and bidirectional overview behavior.
- Prepare a warm market-state contour for the next manual trading phase.
- Keep the implementation incremental and testable.

## Non-Goals

- No migration to universe-wide streaming for all symbols.
- No automatic spread execution.
- No move to `CCXT` or `CCXT Pro` as the primary hot path.
- No change to core spread formulas.
- No hidden live `WS` activity for the entire universe on startup.

## Current Problems

### 1. Discovery Latency Is Too High

`SpreadMonitor` currently refreshes the common universe on a `10s` cadence and the frontend overview also refreshes on a slow timer.

That means:

- a short-lived opportunity may appear and disappear between polls;
- a symbol may reach the live list too late for manual reaction;
- the selected-symbol live bridge is only as useful as the discovery layer that feeds it.

### 2. Frontend Starts the Slow Path Before the Hot Path

When a user selects a new spread symbol, the current flow does this:

- update selection state;
- load symbol details;
- load chart data;
- only then reconnect selected-symbol live `WS` if needed.

This is the wrong priority for trading preparation. The live feed should start first, because it is the only path that makes the selected symbol actionable in real time.

### 3. Selected-Symbol Live Feed Has Cold-Start Cost

`SpreadLiveBridge.connect()` currently performs:

- full disconnect of the previous symbol;
- state reset;
- optional seed from snapshot;
- new exchange subscriptions.

This is acceptable for a narrow phase-2 prototype, but too slow as the manual trading path becomes more important.

### 4. No Warm Shortlist Exists

The system has only two states today:

- cold symbol discovered by overview polling;
- single selected symbol with active live `WS`.

There is no intermediate state for:

- top candidates that are not selected yet but likely to be clicked next;
- already prepared top-of-book data for the highest-priority opportunities;
- handoff from discovery to live trading without full setup cost.

## Design Principles

### Principle 1. Treat Manual Trading as a Pipeline

Manual trading latency should be optimized as one pipeline:

`discovery -> shortlist -> selection -> live feed -> execution preview`

If only one stage is optimized, the bottleneck simply moves downstream.

### Principle 2. Keep Discovery and Live Feed Separate

`SpreadMonitor` and `SpreadLiveBridge` serve different purposes:

- `SpreadMonitor` discovers and ranks opportunities;
- `SpreadLiveBridge` gives a selected symbol a real-time executable view.

The fix is not to collapse them into one service, but to make the handoff between them much cheaper.

### Principle 3. Warm Only What Is Likely to Matter

The design should not prewarm the entire universe. It should prewarm only:

- the currently selected symbol;
- a bounded shortlist of top candidates from live overview.

This keeps resource usage intentional and aligned with manual trading.

## Recommended Approach

The recommended implementation is:

- Step 1: fast path optimization on current architecture;
- Step 2: backend-managed warm shortlist for top candidates.

This gives immediate benefit first, then adds a durable execution-ready contour for the next trading phase.

## Step 1: Fast Path Optimization

### Overview

Step 1 reduces latency without introducing a new subsystem.

It changes:

- discovery cadence;
- frontend selection order;
- live bridge publish cadence.

### 1. Faster `SpreadMonitor` Cadence

Reduce `SpreadMonitor` polling from `10s` to a much faster interval, targeting:

- default: `1s` to `2s`

This keeps the existing polling model but makes discovery meaningfully faster.

Expected effect:

- new opportunities enter the live list earlier;
- `get_latest_snapshot()` is fresher when used as seed state;
- the selected symbol is less likely to be seeded from stale bulk data.

### 2. Faster Frontend Selection Flow

On symbol selection, the frontend should prioritize the hot path:

1. update selected symbol state;
2. if live `WS` mode is active, connect or reconnect selected-symbol `WS` immediately;
3. then load `details` and `chart`;
4. allow `details` and `chart` to run in parallel where safe.

This means live market data does not wait behind secondary UI requests.

### 3. Lower Live Publish Throttle

`SpreadLiveBridge` currently throttles browser updates at `200ms`.

Step 1 should lower this to a tighter range, targeting:

- default: `50ms` to `100ms`

The exact default should stay configurable, but the intention is:

- faster visible response in the trade dock;
- tighter chart tail updates;
- better manual reaction without sending every raw market event to the browser.

### 4. First Useful State Before Full UI Load

The selected-symbol live bridge should become useful as soon as quotes are available.

It must not wait for:

- chart backfill;
- details analytics;
- historical range fetches.

The first valid top-of-book executable spread should appear independently of those slower requests.

## Step 2: Warm Shortlist

### Overview

Step 2 introduces a new backend concept:

- a bounded warm shortlist for top spread candidates.

This shortlist sits between discovery and explicit selected-symbol live `WS`.

### Purpose

The warm shortlist should:

- keep top candidates closer to trading-ready state;
- reduce cold-start latency when a user clicks a newly discovered symbol;
- provide a natural base for manual execution preview later.

### Candidate Selection

Warm shortlist membership should be derived from the live overview, using a bounded top-N set.

Recommended target:

- default: `3` to `10` symbols

Selection priority should be based on:

- highest `display_abs_spread_pct`;
- optionally recency/freshness;
- current manual selection should always remain pinned as highest priority.

### Warm State Scope

Warm shortlist state should be intentionally narrower than full selected-symbol live mode.

Warm state should include at least:

- current best bid/ask on both exchanges;
- quote timestamps and freshness;
- computed executable spread directions;
- enough state to expose an immediate seed payload when the symbol is selected.

Warm state does not need:

- full chart tail integration for every warmed symbol;
- full browser event publishing for all warmed symbols;
- all optional side streams at the same rate as the selected symbol.

### Selected Symbol Priority

The selected symbol must receive priority over all other warmed candidates.

That means:

- selected symbol gets the most aggressive refresh/publish behavior;
- selected symbol can attach optional streams first;
- non-selected warmed symbols may use a lighter-weight market-state contour.

### Handoff Model

When a user clicks a warmed symbol:

- the selected-symbol live bridge should reuse the existing warm state if available;
- the UI should receive a first meaningful payload immediately;
- any remaining stream upgrades can happen after that handoff.

The key goal is to avoid the current full cold-start reconnect path for the most likely candidates.

## Backend Design

### `SpreadMonitor`

`SpreadMonitor` remains the discovery and ranking owner.

Changes:

- lower default poll interval;
- keep latest snapshots fresh enough to support live seeding;
- expose a clean top-candidates view that the warm shortlist can consume.

It should not become responsible for managing exchange `WS` subscriptions directly.

### `SpreadLiveBridge`

`SpreadLiveBridge` remains the selected-symbol owner.

Changes in Step 1:

- lower publish throttle;
- prefer immediate symbol activation over secondary UI work;
- avoid unnecessary delay before first useful payload.

Changes in Step 2:

- accept seed state from a warm shortlist source;
- support promotion of a warmed candidate to selected-symbol priority;
- keep the selected-symbol state contract stable for the frontend.

### New Warm Shortlist Manager

A new backend component should be introduced in Step 2:

- `SpreadWarmPool` or `SpreadWarmShortlist`

Responsibilities:

- subscribe or maintain warm state for bounded top candidates;
- react to changes in live overview ranking;
- keep selected symbol pinned;
- expose warm state lookup by `canonical_symbol`;
- hand off seed data to `SpreadLiveBridge`.

This component should not own UI contracts directly. It should remain an internal market-state service.

## Frontend Design

### Selection Flow

The frontend selection flow should be updated so the selected symbol becomes live-first instead of details-first.

Target order:

- update selected symbol;
- start or reconnect live `WS` immediately if active;
- render the rest of the panel around that live state.

### Trade Dock Behavior

The trade dock should prioritize:

- immediate connection state;
- immediate live executable spread;
- freshness and validity.

Details and chart are still important, but they should not block the trading view from becoming live.

### Chart Behavior

Chart loading should remain decoupled from live feed activation.

If live `WS` is active:

- the live tail can start as soon as live spread state becomes valid;
- historical chart requests may complete afterward.

## Configuration

New or adjusted config values should be explicit.

### Step 1

- `SPREAD_MONITOR_INTERVAL_SECONDS`
  - reduce default from `10.0` toward `1.0` or `2.0`
- `SPREAD_LIVE_THROTTLE_MS`
  - add explicit config for live bridge publish throttle

### Step 2

- `SPREAD_WARM_SHORTLIST_SIZE`
  - bounded top candidate count
- optional warm-pool freshness settings
- optional selected-symbol priority settings

## Testing Strategy

### Step 1 Tests

- `SpreadMonitor` cadence/config tests
- frontend selection-order tests
- selected-symbol live `WS` reconnect-before-details tests
- live bridge throttle/config tests

### Step 2 Tests

- warm shortlist membership updates from overview ranking
- selected symbol stays pinned in warm shortlist
- warmed symbol promotion to selected live feed
- no regressions in selected-symbol-only public contract

### Regression Focus

The following invariants must remain protected:

- selected-symbol semantics remain explicit and user-driven;
- no universe-wide live `WS` startup;
- live spread still uses executable quote-based math;
- chart/details payloads remain backward compatible unless changed intentionally on both sides.

## Risks

### Resource Usage

A faster `SpreadMonitor` cadence and a warm shortlist both increase load:

- more frequent bulk snapshot fetches;
- more frequent exchange `WS` subscriptions or updates;
- more CPU work for ranking and state transitions.

This must stay bounded and configurable.

### Complexity Drift

If the warm shortlist is allowed to grow into a second full live-trading stack, the design will become harder to maintain.

It must stay narrowly scoped:

- prewarm top candidates;
- support fast handoff;
- do not become a parallel universal market-data engine.

### Hidden Semantics Drift

The selected symbol must remain the only fully user-visible live feed in this phase.

Warm shortlist behavior should stay internal unless a later UI spec intentionally exposes it.

## Acceptance Criteria

- new opportunities appear in the shortlist noticeably faster than under the current `10s` polling model;
- selecting a symbol no longer waits for `details/chart` before starting live `WS`;
- selected-symbol live spread becomes visible faster after manual selection;
- live bridge throttle is configurable and lower-latency than the current default;
- a bounded warm shortlist exists for top candidates;
- promoting a warmed candidate to selected symbol does not require a full cold start;
- the design remains compatible with the next manual spread-trading phase.

## Recommendation

Proceed in two phases:

1. implement Step 1 first to get immediate, low-risk latency wins;
2. implement Step 2 immediately after, because manual spread trading will otherwise still inherit cold-start behavior at the point of action.
