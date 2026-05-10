# Spread Market Entry Latency Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Switch manual spread entry to market execution and remove the worst Binance order-placement latency from the spread execution path.

**Architecture:** Keep the spread execution domain in `backend/core/spread_execution.py`, but add explicit market-entry behavior and exchange-specific fast-path helpers for execution-critical Binance requests. Preserve the existing active-position lifecycle so `OPENING`, `OPEN`, `CLOSE_FAILED`, and recovery still work after the execution-mode change.

**Tech Stack:** Python, aiohttp exchange adapters, SQLite repository layer, vanilla JS spread UI, pytest.

---

### Task 1: Lock Behavior With Tests

**Files:**
- Modify: `C:\codex\funding-sniper-gemini-v5\tests\test_spread_execution_service.py`
- Modify: `C:\codex\funding-sniper-gemini-v5\tests\test_frontend_spread_scanner.py`
- Modify: `C:\codex\funding-sniper-gemini-v5\tests\test_bybit_trading_api.py`

- [ ] Add failing tests for market-entry spread open.
- [ ] Add failing tests that spread service uses fast market-order helpers when available.
- [ ] Add failing tests that the frontend payload declares market entry and no longer hard-requires manual limit prices.
- [ ] Run the narrow test set and confirm failures are caused by missing market-entry behavior.

### Task 2: Add Fast Execution Primitives

**Files:**
- Modify: `C:\codex\funding-sniper-gemini-v5\backend\core\exchanges\binance.py`
- Modify: `C:\codex\funding-sniper-gemini-v5\backend\core\exchanges\bybit.py`

- [ ] Add public market-order helper(s) for spread execution.
- [ ] Use direct REST on Binance for fast market execution instead of the long WS fallback chain.
- [ ] Keep Bybit behavior correct and compatible with already-set leverage responses.
- [ ] Run adapter tests and confirm green.

### Task 3: Move Spread Entry To Market

**Files:**
- Modify: `C:\codex\funding-sniper-gemini-v5\backend\core\spread_execution.py`
- Modify: `C:\codex\funding-sniper-gemini-v5\backend\storage\spread_models.py`

- [ ] Update spread execution payload handling to default to `MARKET` entry.
- [ ] Route entry through market-order helpers and keep quantity normalization.
- [ ] Route close/flatten/recover through the fast market path when supported.
- [ ] Preserve `OPENING -> OPEN` refresh semantics for any exchange returning `NEW`.
- [ ] Run spread execution service tests and confirm green.

### Task 4: Align Frontend Trade Dock

**Files:**
- Modify: `C:\codex\funding-sniper-gemini-v5\frontend\js\spread-scanner.js`
- Modify: `C:\codex\funding-sniper-gemini-v5\frontend\index.html`

- [ ] Make the trade payload explicitly request market entry.
- [ ] Stop blocking manual spread entry on limit-price form validation.
- [ ] Adjust the dock copy so the user understands open/close are market-based.
- [ ] Run frontend spread tests and confirm green.

### Task 5: Verify End-to-End Slice

**Files:**
- Modify: `C:\codex\funding-sniper-gemini-v5\tests\test_main_spread_ws_integration.py`

- [ ] Add or update any websocket-facing regression that depends on the new market-entry flow.
- [ ] Run the full targeted spread/bybit suite.
- [ ] Confirm the output is clean and all relevant tests pass.
