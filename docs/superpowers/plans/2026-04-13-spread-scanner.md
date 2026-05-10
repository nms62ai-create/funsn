# Spread Scanner Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the first integrated `Spread Scanner` contour inside `Funding Sniper`, including backend monitoring, storage, WebSocket contracts, UI tab, and tests, without affecting existing funding/trading behavior.

**Architecture:** Add a separate spread domain and monitor pipeline that reuses existing exchange metadata/funding hooks where appropriate, persists aggregated spread history in SQLite, and exposes a dedicated UI tab through new WebSocket contracts. Keep lifecycle integration shallow by wiring the new contour into startup/shutdown and the existing WebSocket gateway, while isolating spread internals into focused modules.

**Tech Stack:** Python 3.11+, asyncio, aiohttp, SQLite/aiosqlite, Vanilla JS, WebSocket, CSS

---

### Task 1: Add spread domain models and storage tests

**Files:**
- Create: `backend/storage/spread_models.py`
- Create: `tests/test_spread_models.py`
- Modify: `backend/storage/database.py`
- Test: `tests/test_spread_models.py`

- [ ] Step 1: Write failing tests for spread formulas, event state helpers, and candle bucket data conversion.
- [ ] Step 2: Run `pytest tests/test_spread_models.py -v` and verify the failures are caused by missing spread model code.
- [ ] Step 3: Implement minimal spread dataclasses/enums/helpers for snapshots, events, candles, and phase-2 stubs.
- [ ] Step 4: Extend `backend/storage/database.py` schema bootstrap with additive spread tables and setting defaults using the project’s current migration style.
- [ ] Step 5: Run `pytest tests/test_spread_models.py -v` and confirm green.

### Task 2: Add symbol normalization and matching

**Files:**
- Create: `backend/core/spread_symbol_registry.py`
- Create: `backend/core/spread_symbol_matcher.py`
- Create: `tests/test_spread_symbol_matcher.py`
- Test: `tests/test_spread_symbol_matcher.py`

- [ ] Step 1: Write failing tests for canonical normalization, common-universe matching, and inactive/unsupported symbol filtering.
- [ ] Step 2: Run `pytest tests/test_spread_symbol_matcher.py -v` and verify expected failures.
- [ ] Step 3: Implement deterministic matcher logic for common Binance/Bybit USDT perpetual symbols and registry read models.
- [ ] Step 4: Keep the interface extensible for future exchanges without implementing their matching heuristics.
- [ ] Step 5: Run `pytest tests/test_spread_symbol_matcher.py -v` and confirm green.

### Task 3: Add metrics, event tracker, and aggregation

**Files:**
- Create: `backend/core/spread_metrics.py`
- Create: `backend/core/spread_event_tracker.py`
- Create: `backend/core/spread_aggregator.py`
- Create: `tests/test_spread_event_tracker.py`
- Create: `tests/test_spread_aggregator.py`
- Test: `tests/test_spread_event_tracker.py`
- Test: `tests/test_spread_aggregator.py`

- [ ] Step 1: Write failing tests for raw/executable spread formulas, 60-second qualification, event end conditions, and candle aggregation.
- [ ] Step 2: Run the targeted pytest commands and verify failures are behavioral, not syntax/setup errors.
- [ ] Step 3: Implement the symmetric raw spread formula and both executable spread directions in one shared helper module.
- [ ] Step 4: Implement event tracking with `started_at`, `qualified_at`, `last_seen_at`, `ended_at`, duration, and peak/latest spread updates.
- [ ] Step 5: Implement candle aggregation for `1m`, `5m`, `15m`, `1h`, `4h`.
- [ ] Step 6: Run `pytest tests/test_spread_event_tracker.py tests/test_spread_aggregator.py -v` and confirm green.

### Task 4: Add repository layer

**Files:**
- Create: `backend/storage/spread_repository.py`
- Create: `tests/test_spread_repository.py`
- Modify: `backend/storage/database.py`
- Test: `tests/test_spread_repository.py`

- [ ] Step 1: Write failing tests for symbol-map upsert, candle upsert/read, active-event persistence, and threshold settings read/write.
- [ ] Step 2: Run `pytest tests/test_spread_repository.py -v` and verify failures.
- [ ] Step 3: Implement a focused repository layer that uses the existing `Database` connection but isolates spread SQL from general storage methods.
- [ ] Step 4: Add read APIs needed for overview/history/details without exposing raw SQL to monitor/UI code.
- [ ] Step 5: Run `pytest tests/test_spread_repository.py -v` and confirm green.

### Task 5: Add market provider abstraction and provider tests

**Files:**
- Create: `backend/core/exchanges/spread_market_provider_base.py`
- Create: `backend/core/exchanges/binance_spread_provider.py`
- Create: `backend/core/exchanges/bybit_spread_provider.py`
- Create: `backend/core/exchanges/okx_spread_provider.py`
- Create: `backend/core/exchanges/mexc_spread_provider.py`
- Create: `backend/core/exchanges/bitget_spread_provider.py`
- Create: `backend/core/exchanges/bingx_spread_provider.py`
- Create: `tests/test_spread_providers.py`
- Test: `tests/test_spread_providers.py`

- [ ] Step 1: Write failing tests for provider snapshot normalization and provider contract behavior using controlled adapter/provider doubles.
- [ ] Step 2: Run `pytest tests/test_spread_providers.py -v` and verify failures.
- [ ] Step 3: Implement the provider base contract and concrete Binance/Bybit providers.
- [ ] Step 4: Add future-exchange stub classes that clearly fail with intentional “not implemented” behavior while satisfying the interface.
- [ ] Step 5: Run `pytest tests/test_spread_providers.py -v` and confirm green.

### Task 6: Add SpreadMonitor

**Files:**
- Create: `backend/core/spread_monitor.py`
- Create: `tests/test_spread_monitor.py`
- Test: `tests/test_spread_monitor.py`

- [ ] Step 1: Write failing tests for monitor lifecycle, common-universe loading, snapshot recomputation cadence behavior, qualified overview generation, and history persistence calls.
- [ ] Step 2: Run `pytest tests/test_spread_monitor.py -v` and verify failures.
- [ ] Step 3: Implement `SpreadMonitor` to compose matcher, providers, tracker, aggregator, and repository.
- [ ] Step 4: Expose monitor APIs for current overview, history by timeframe, symbol details, and threshold update.
- [ ] Step 5: Run `pytest tests/test_spread_monitor.py -v` and confirm green.

### Task 7: Integrate spread lifecycle and WebSocket contracts

**Files:**
- Modify: `backend/main.py`
- Modify: `backend/config.py`
- Create: `tests/test_main_spread_ws_integration.py`
- Test: `tests/test_main_spread_ws_integration.py`

- [ ] Step 1: Write failing integration tests for startup/shutdown wiring, `get_spread_overview`, `get_spread_history`, `set_spread_threshold`, `get_spread_settings`, `get_spread_symbol_details`, and spread broadcasts.
- [ ] Step 2: Run `pytest tests/test_main_spread_ws_integration.py -v` and verify failures.
- [ ] Step 3: Add config defaults such as spread threshold, cadence, and near-zero convergence threshold.
- [ ] Step 4: Wire `SpreadMonitor` into startup/shutdown and WebSocket init payloads without disturbing current funding/trading behavior.
- [ ] Step 5: Add new broadcast and request/response serializers in `main.py`.
- [ ] Step 6: Run `pytest tests/test_main_spread_ws_integration.py -v` and confirm green.

### Task 8: Add Spread Scanner frontend shell

**Files:**
- Modify: `frontend/index.html`
- Modify: `frontend/css/style.css`
- Modify: `frontend/js/app.js`
- Create: `frontend/js/spread-scanner.js`
- Create: `frontend/js/spread-chart.js`
- Test: `tests/test_frontend_spread_scanner.py`

- [ ] Step 1: Write failing frontend/integration tests for tab activation, overview render, symbol selection, timeframe switching, and details rendering.
- [ ] Step 2: Run `pytest tests/test_frontend_spread_scanner.py -v` and verify failures.
- [ ] Step 3: Add the `Spread Scanner` tab and layout to the existing dashboard.
- [ ] Step 4: Implement overview list rendering, threshold interaction, sort handling, symbol selection, and request flow in `spread-scanner.js`.
- [ ] Step 5: Implement chart lifecycle and backend-history rendering in `spread-chart.js` with a design that supports future `Price Overlay`.
- [ ] Step 6: Register the new module in `app.js` and hook it into tab loading behavior.
- [ ] Step 7: Run `pytest tests/test_frontend_spread_scanner.py -v` and confirm green.

### Task 9: Add analytics/detail responses and convergence stats

**Files:**
- Modify: `backend/core/spread_monitor.py`
- Modify: `backend/storage/spread_repository.py`
- Modify: `frontend/js/spread-scanner.js`
- Create: `tests/test_spread_history_stats.py`
- Test: `tests/test_spread_history_stats.py`

- [ ] Step 1: Write failing tests for z-score, period min/max, and average convergence calculations, including “insufficient history” behavior.
- [ ] Step 2: Run `pytest tests/test_spread_history_stats.py -v` and verify failures.
- [ ] Step 3: Implement stats helpers and symbol-detail payload assembly using stored candles and persisted event history.
- [ ] Step 4: Render the details card from these stats with empty-state handling instead of frontend-side recomputation.
- [ ] Step 5: Run `pytest tests/test_spread_history_stats.py -v` and confirm green.

### Task 10: Harden and verify full spread sweep

**Files:**
- Modify: `backend/core/spread_monitor.py`
- Modify: `backend/core/exchanges/binance_spread_provider.py`
- Modify: `backend/core/exchanges/bybit_spread_provider.py`
- Modify: `tests/test_spread_monitor.py`
- Modify: `tests/test_main_spread_ws_integration.py`
- Modify: `tests/test_frontend_spread_scanner.py`

- [ ] Step 1: Add failing tests for provider reconnect resilience, empty-history responses, missing-provider snapshots, and threshold changes during runtime.
- [ ] Step 2: Run targeted pytest commands and verify failures.
- [ ] Step 3: Add the minimal error handling and guard clauses needed to keep the contour stable under partial market-data loss.
- [ ] Step 4: Re-run targeted spread tests, then run the full relevant suite covering storage, monitor, WebSocket, and frontend integration.
- [ ] Step 5: Record any compromises inline in code comments only where behavior would otherwise be non-obvious.

### Task 11: Add phase-2 execution hooks without execution logic

**Files:**
- Modify: `backend/storage/spread_models.py`
- Modify: `backend/storage/spread_repository.py`
- Modify: `backend/core/spread_monitor.py`
- Create: `tests/test_spread_phase2_stubs.py`
- Test: `tests/test_spread_phase2_stubs.py`

- [ ] Step 1: Write failing tests for serialization and storage of phase-2 stub fields such as direction, notional, open/close thresholds, hold time, and execution status.
- [ ] Step 2: Run `pytest tests/test_spread_phase2_stubs.py -v` and verify failures.
- [ ] Step 3: Add non-executing stub models/interfaces and repository placeholders without introducing any trading behavior.
- [ ] Step 4: Run `pytest tests/test_spread_phase2_stubs.py -v` and confirm green.

### Task 12: Final verification

**Files:**
- Modify: `README.md` (only if needed to document the new tab and feature entry point)

- [ ] Step 1: Run the full spread-related test suite.
- [ ] Step 2: Run the existing regression-sensitive tests for funding/trading/main integration that could be affected by startup, storage, or WebSocket changes.
- [ ] Step 3: Launch the app locally and verify the new tab loads, overview updates, history requests resolve, and existing tabs still behave normally.
- [ ] Step 4: Summarize changed files and implementation compromises for handoff.
