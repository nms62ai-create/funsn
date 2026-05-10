# Spread Scanner Live WS Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a selected-symbol live `WS` bridge for `Spread Scanner` that streams executable spread state in near real time after `Connect WS`, including reconnect and stale-state handling.

**Architecture:** Keep the existing polling scanner for discovery and add a separate selected-symbol live bridge for `bid/ask + public trades`. The backend aggregates exchange updates into a normalized live state, throttles UI delivery to roughly `5 Hz`, and invalidates state when either side becomes stale or reconnecting.

**Tech Stack:** Python backend, aiohttp WebSocket API, Binance/Bybit public WS, vanilla JS frontend, pytest

---

### Task 1: Lock failing tests for live bridge contract

**Files:**
- Modify: `tests/test_main_spread_ws_integration.py`
- Modify: `tests/test_frontend_spread_scanner.py`
- Create or modify: `tests/test_spread_live_bridge.py`

- [ ] Add failing backend tests for `connect_spread_ws`, `disconnect_spread_ws`, live state payloads, and reconnect-aware status transitions.
- [ ] Add failing tests for selected-symbol-only activation and `5 Hz` throttled publishing semantics at the contract level.
- [ ] Add failing frontend tests for `Connect WS` button flow, selected-symbol binding, and live-state rendering hooks.
- [ ] Run the targeted tests and confirm they fail for the expected reasons.

### Task 2: Implement backend live spread bridge

**Files:**
- Create: `backend/core/spread_live_bridge.py`
- Modify: `backend/core/exchanges/binance.py`
- Modify: `backend/core/exchanges/bybit.py`
- Modify: `backend/main.py`

- [ ] Add a focused live bridge object that manages selected-symbol public `WS` subscriptions for both exchanges.
- [ ] Capture best `bid/ask` and public trade updates for the active symbol only.
- [ ] Normalize live state into:
  - quote timestamps,
  - trade timestamps,
  - raw spread,
  - executable sell spread,
  - executable buy spread,
  - best signed executable spread,
  - `trade_action`,
  - validity and stale state.
- [ ] Add backend throttling for UI updates at roughly `5 Hz`.
- [ ] Expose explicit connection states: `Disconnected`, `Connecting`, `Connected`, `Reconnecting`, `Stale`.
- [ ] Run the targeted backend tests until green.

### Task 3: Implement reconnect and stale handling

**Files:**
- Modify: `backend/core/spread_live_bridge.py`
- Modify: `tests/test_spread_live_bridge.py`

- [ ] Add bounded reconnect backoff for unexpected exchange `WS` drops.
- [ ] Ensure explicit user disconnect cancels reconnect attempts.
- [ ] Mark live state invalid while reconnecting or when either side is stale for more than `1000 ms`.
- [ ] Require fresh quotes from both exchanges before restoring valid live spread after reconnect.
- [ ] Run reconnect/staleness tests until green.

### Task 4: Wire frontend live state and chart tail

**Files:**
- Modify: `frontend/js/spread-scanner.js`
- Modify: `frontend/js/spread-chart.js`
- Modify: `frontend/index.html`
- Modify: `frontend/css/style.css`

- [ ] Make `Connect WS` actually request backend live bridge startup for the selected symbol.
- [ ] Make `Disconnect WS` shut down the live bridge and stop reconnect attempts.
- [ ] Show live bridge connection state in the trade dock.
- [ ] Feed the chart with a real-time executable-spread tail without replacing historical/backfill data.
- [ ] Keep `raw spread` as a secondary live analytical layer.
- [ ] Preserve paused viewport behavior so manual historical browsing still blocks auto-jump.
- [ ] Run frontend tests until green.

### Task 5: Regression verification

**Files:**
- No code changes required unless regressions are found

- [ ] Run the spread scanner regression suite.
- [ ] Run a local runtime smoke for:
  - selected symbol,
  - connect/disconnect flow,
  - live chart updates,
  - reconnect display state,
  - stale handling when one side drops.
- [ ] Confirm no regression in polling scanner, chart backfill, and bidirectional overview.
