# Spread Scanner Bidirectional Overview Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Convert `Spread Scanner` overview into a bidirectional signed scanner, rename `Qualified` to `Устойчивый спред`, and show live opportunities above threshold in either direction.

**Architecture:** Backend overview generation becomes direction-aware by normalizing each symbol to a single best executable side and tracking stability per direction. Frontend overview rendering switches to signed display values and new labeling while keeping chart/details payloads intact.

**Tech Stack:** Python backend, aiohttp WebSocket API, vanilla JS frontend, pytest

---

### Task 1: Lock failing tests for bidirectional overview contract

**Files:**
- Modify: `tests/test_spread_monitor.py`
- Modify: `tests/test_main_spread_ws_integration.py`
- Modify: `tests/test_frontend_spread_scanner.py`

- [ ] Add failing backend tests for signed `display_spread_pct`, `trade_action`, and bidirectional live filtering.
- [ ] Add failing frontend tests for `Устойчивый спред` label and signed row rendering.
- [ ] Run the targeted tests and confirm they fail for the expected reasons.

### Task 2: Implement bidirectional overview normalization in backend

**Files:**
- Modify: `backend/core/spread_monitor.py`

- [ ] Add best-direction normalization helpers for overview items.
- [ ] Track threshold/qualification using the active executable side instead of hard-coded `LB/SB`.
- [ ] Return normalized overview fields while preserving existing snapshot/detail data.
- [ ] Run targeted backend tests until green.

### Task 3: Update WebSocket overview consumers and UI labels

**Files:**
- Modify: `frontend/js/spread-scanner.js`
- Modify: `frontend/index.html`

- [ ] Rename `Qualified` button/state text to `Устойчивый спред`.
- [ ] Render signed overview metric with color by sign using normalized backend fields.
- [ ] Keep one-row-per-symbol selection behavior unchanged.
- [ ] Run frontend tests until green.

### Task 4: Regression verification

**Files:**
- No code changes required unless regressions are found

- [ ] Run spread scanner regression suite.
- [ ] Confirm no breakage in chart/details/lazy-start flows.
