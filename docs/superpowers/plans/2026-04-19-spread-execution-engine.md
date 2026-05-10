# Spread Execution Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a manual spread execution engine with symmetric two-leg entry, active PnL tracking, close controls, and persisted spread trade history.

**Architecture:** Add a dedicated spread execution contour beside scanner analytics. Persist positions and legs in SQLite, orchestrate execution in backend services, expose the lifecycle via WS handlers/contracts, and render execution controls, active position state, and history in the Spread tab.

**Tech Stack:** Python, aiohttp, SQLite, vanilla JS, WebSocket transport, pytest

---

### Task 1: Add spread execution persistence model

**Files:**
- Modify: `C:/codex/funding-sniper-gemini-v5/backend/storage/database.py`
- Modify: `C:/codex/funding-sniper-gemini-v5/backend/storage/spread_models.py`
- Modify: `C:/codex/funding-sniper-gemini-v5/backend/storage/spread_repository.py`
- Test: `C:/codex/funding-sniper-gemini-v5/tests/test_spread_repository.py`

- [ ] Step 1: Write failing repository tests for spread positions, legs, and history.
- [ ] Step 2: Run `pytest C:/codex/funding-sniper-gemini-v5/tests/test_spread_repository.py -v` and confirm the new tests fail for missing repository behavior.
- [ ] Step 3: Add SQLite schema and spread execution dataclasses.
- [ ] Step 4: Implement repository read/write methods for active positions and history.
- [ ] Step 5: Re-run `pytest C:/codex/funding-sniper-gemini-v5/tests/test_spread_repository.py -v` and make it pass.

### Task 2: Add spread execution service and tracker

**Files:**
- Create: `C:/codex/funding-sniper-gemini-v5/backend/core/spread_execution.py`
- Test: `C:/codex/funding-sniper-gemini-v5/tests/test_spread_execution_service.py`

- [ ] Step 1: Write failing service tests for open, active snapshot updates, close, and error states.
- [ ] Step 2: Run `pytest C:/codex/funding-sniper-gemini-v5/tests/test_spread_execution_service.py -v` and confirm failure.
- [ ] Step 3: Implement minimal service logic for symmetric limit entry, mark-price PnL snapshots, market close, and persistence handoff.
- [ ] Step 4: Re-run `pytest C:/codex/funding-sniper-gemini-v5/tests/test_spread_execution_service.py -v` and make it pass.

### Task 3: Expose spread execution through WS transport

**Files:**
- Create: `C:/codex/funding-sniper-gemini-v5/backend/ws/contracts/spread_execution.py`
- Create: `C:/codex/funding-sniper-gemini-v5/backend/ws/handlers/spread_execution.py`
- Modify: `C:/codex/funding-sniper-gemini-v5/backend/app_context.py`
- Modify: `C:/codex/funding-sniper-gemini-v5/backend/main.py`
- Test: `C:/codex/funding-sniper-gemini-v5/tests/test_main_spread_ws_integration.py`

- [ ] Step 1: Write failing WS integration tests for open, close, active positions, and history commands.
- [ ] Step 2: Run `pytest C:/codex/funding-sniper-gemini-v5/tests/test_main_spread_ws_integration.py -v` and confirm failure.
- [ ] Step 3: Implement contracts, handlers, router registration, and app wiring.
- [ ] Step 4: Re-run `pytest C:/codex/funding-sniper-gemini-v5/tests/test_main_spread_ws_integration.py -v` and make it pass.

### Task 4: Add frontend spread execution API and UI

**Files:**
- Modify: `C:/codex/funding-sniper-gemini-v5/frontend/index.html`
- Modify: `C:/codex/funding-sniper-gemini-v5/frontend/css/style.css`
- Modify: `C:/codex/funding-sniper-gemini-v5/frontend/js/api/spread-api.js`
- Modify: `C:/codex/funding-sniper-gemini-v5/frontend/js/spread-scanner.js`
- Test: `C:/codex/funding-sniper-gemini-v5/tests/test_frontend_spread_scanner.py`

- [ ] Step 1: Write failing source-contract tests for spread execution controls, active-position card, and history section.
- [ ] Step 2: Run `pytest C:/codex/funding-sniper-gemini-v5/tests/test_frontend_spread_scanner.py -v` and confirm failure.
- [ ] Step 3: Add UI markup, API methods, event handling, and rendering logic for position snapshots/history.
- [ ] Step 4: Re-run `pytest C:/codex/funding-sniper-gemini-v5/tests/test_frontend_spread_scanner.py -v` and make it pass.

### Task 5: Verify the integrated spread execution contour

**Files:**
- Test: `C:/codex/funding-sniper-gemini-v5/tests/test_spread_repository.py`
- Test: `C:/codex/funding-sniper-gemini-v5/tests/test_spread_execution_service.py`
- Test: `C:/codex/funding-sniper-gemini-v5/tests/test_main_spread_ws_integration.py`
- Test: `C:/codex/funding-sniper-gemini-v5/tests/test_frontend_spread_scanner.py`

- [ ] Step 1: Run the targeted spread execution test set.
- [ ] Step 2: Fix any regressions in backend or frontend contracts.
- [ ] Step 3: Re-run the targeted test set until clean.
