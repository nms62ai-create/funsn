# Spread Monitoring Latency Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Reduce spread-discovery latency and selected-symbol live-feed startup time, then add a bounded warm shortlist so manual spread trading no longer starts from a cold symbol.

**Architecture:** Implement this in two phases. Phase 1 keeps the current poll-based scanner and selected-symbol live `WS`, but makes them faster by reducing `SpreadMonitor` cadence, prioritizing `connect_spread_ws` ahead of `details/chart`, and lowering live publish throttle. Phase 2 adds a backend-managed warm shortlist that keeps top candidates near execution-ready state and hands warm seed data to `SpreadLiveBridge`.

**Tech Stack:** Python 3.13, `asyncio`, `aiohttp`, vanilla JavaScript, WebSocket, `pytest`

---

## File Structure

### Backend files to create

- `backend/core/spread_warm_pool.py`
  Bounded warm-shortlist manager for top spread candidates, selected-symbol pinning, warm-state lookup, and handoff to `SpreadLiveBridge`.
- `tests/test_spread_warm_pool.py`
  Unit tests for warm shortlist membership, pinning, and seed handoff behavior.

### Backend files to modify

- `backend/config.py`
  Add explicit live-throttle and warm-shortlist config values; lower default spread poll interval.
- `backend/core/spread_monitor.py`
  Lower default cadence through config, add a focused top-candidates view for warm shortlist consumption, and preserve fresh snapshot access for seeding.
- `backend/core/spread_live_bridge.py`
  Lower throttle, support warm-state seed reuse, and preserve selected-symbol-only public contract.
- `backend/main.py`
  Wire the warm shortlist manager and seed `SpreadLiveBridge` from it without changing explicit selected-symbol semantics.
- `backend/ws/handlers/spread.py`
  Keep spread `WS` handlers stable while allowing `connect_spread_ws` to benefit from warm-state handoff.

### Frontend files to modify

- `frontend/js/spread-scanner.js`
  Reorder selected-symbol flow so live `WS` connects before `details/chart`, and allow `details/chart` to load in parallel after live activation.
- `frontend/js/spread/spread-data.js`
  Keep spread data helpers aligned with reordered frontend flow if additional helper methods are needed.

### Test files to modify

- `tests/test_spread_monitor.py`
  Add cadence/top-candidates coverage without changing spread math.
- `tests/test_main_spread_ws_integration.py`
  Keep selected-symbol-only `WS` behavior stable while adding faster connect/handoff expectations.
- `tests/test_spread_live_bridge.py`
  Add or extend tests for throttle tuning and warm-state seeding, if this file already exists in the repo.
- `tests/test_frontend_spread_scanner.py`
  Add source/behavior tests for the new selection order and faster live activation.

## Implementation Notes

- Do not start with the warm shortlist. First reduce latency on the current architecture so existing flows get faster immediately.
- Preserve the explicit selected-symbol live `WS` activation model. No universe-wide live `WS` startup is allowed in this plan.
- `SpreadMonitor` remains the discovery owner. `SpreadLiveBridge` remains the selected-symbol owner. `SpreadWarmPool` is only the handoff layer.
- Keep wire contracts stable unless both backend and frontend are changed together with tests.
- Follow TDD: each phase starts with failing tests that encode the latency contract being introduced.

## Commands Reference

- Focused backend latency tests:
  - `pytest tests/test_spread_monitor.py tests/test_main_spread_ws_integration.py -v`
- Focused live-bridge tests:
  - `pytest tests/test_spread_live_bridge.py -v`
- Focused frontend spread tests:
  - `pytest tests/test_frontend_spread_scanner.py -v`
- Warm shortlist tests:
  - `pytest tests/test_spread_warm_pool.py -v`
- Wider regression sweep:
  - `pytest tests/test_spread_monitor.py tests/test_main_spread_ws_integration.py tests/test_frontend_spread_scanner.py tests/test_frontend_api_clients.py tests/test_spread_frontend_modules.py tests/test_main_ws_broadcast.py -v`

### Task 1: Lock In Phase 1 Latency Expectations With Failing Tests

**Files:**
- Modify: `tests/test_spread_monitor.py`
- Modify: `tests/test_main_spread_ws_integration.py`
- Modify: `tests/test_frontend_spread_scanner.py`

- [ ] **Step 1: Add a failing test for faster spread-monitor cadence defaults**

```python
def test_spread_monitor_uses_low_latency_poll_interval_default():
    monitor = SpreadMonitor(..., poll_interval_seconds=config.SPREAD_MONITOR_INTERVAL_SECONDS)
    assert monitor.poll_interval_seconds <= 2.0
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_spread_monitor.py::test_spread_monitor_uses_low_latency_poll_interval_default -v`
Expected: FAIL because current default is still `10.0`

- [ ] **Step 3: Add a failing frontend selection-order test**

```python
def test_spread_scanner_connects_live_ws_before_details_and_chart():
    source = Path("frontend/js/spread-scanner.js").read_text(encoding="utf-8")
    select_body = extract_select_symbol_body(source)
    assert select_body.index("toggleSpreadWsConnection") < select_body.index("loadDetails")
    assert select_body.index("toggleSpreadWsConnection") < select_body.index("loadChart")
```

- [ ] **Step 4: Run test to verify it fails**

Run: `pytest tests/test_frontend_spread_scanner.py::test_spread_scanner_connects_live_ws_before_details_and_chart -v`
Expected: FAIL because `loadDetails/loadChart` currently run first

- [ ] **Step 5: Add a failing live-bridge throttle expectation**

```python
def test_main_spread_live_bridge_uses_low_latency_throttle():
    import main
    assert getattr(main.spread_live_bridge, "_throttle_ms", 10_000) <= 100
```

- [ ] **Step 6: Run focused baseline suite**

Run: `pytest tests/test_spread_monitor.py tests/test_main_spread_ws_integration.py tests/test_frontend_spread_scanner.py -v`
Expected: existing tests pass, new phase-1 latency tests fail

### Task 2: Implement Phase 1 Fast Path Optimization

**Files:**
- Modify: `backend/config.py`
- Modify: `backend/core/spread_monitor.py`
- Modify: `backend/core/spread_live_bridge.py`
- Modify: `backend/main.py`
- Modify: `frontend/js/spread-scanner.js`
- Modify: `frontend/js/spread/spread-data.js`
- Test: `tests/test_spread_monitor.py`
- Test: `tests/test_main_spread_ws_integration.py`
- Test: `tests/test_frontend_spread_scanner.py`

- [ ] **Step 1: Lower default scanner cadence and add explicit live throttle config**

In `backend/config.py`, change/add:

```python
SPREAD_MONITOR_INTERVAL_SECONDS = float(os.getenv("SPREAD_MONITOR_INTERVAL_SECONDS", "2.0"))
SPREAD_LIVE_THROTTLE_MS = int(os.getenv("SPREAD_LIVE_THROTTLE_MS", "75"))
```

- [ ] **Step 2: Wire the new live throttle into `SpreadLiveBridge` creation**

In `backend/main.py`, pass:

```python
throttle_ms=config.SPREAD_LIVE_THROTTLE_MS
```

when constructing `SpreadLiveBridge`.

- [ ] **Step 3: Reorder selected-symbol frontend activation**

In `frontend/js/spread-scanner.js`, update `selectSymbol(symbol)` so the hot path becomes:

```javascript
this.selectedSymbol = symbol;
...
if (shouldReconnectWs) {
    await this.toggleSpreadWsConnection({ forceConnect: true });
}
await Promise.all([
    this.loadDetails(symbol),
    this.loadChart(symbol),
]);
```

If `toggleSpreadWsConnection` is not needed, keep the no-`WS` path behavior unchanged.

- [ ] **Step 4: Ensure live `WS` connect does not wait on `details/chart` in startup paths**

Review `load()` and any other symbol-selection entry points so live activation remains independent of slower requests.

- [ ] **Step 5: Run focused latency tests**

Run: `pytest tests/test_spread_monitor.py tests/test_main_spread_ws_integration.py tests/test_frontend_spread_scanner.py -v`
Expected: PASS

- [ ] **Step 6: Run wider regression sweep**

Run: `pytest tests/test_spread_monitor.py tests/test_main_spread_ws_integration.py tests/test_frontend_spread_scanner.py tests/test_frontend_api_clients.py tests/test_spread_frontend_modules.py tests/test_main_ws_broadcast.py -v`
Expected: PASS

### Task 3: Lock In Warm Shortlist Contract With Failing Tests

**Files:**
- Create: `tests/test_spread_warm_pool.py`
- Modify: `tests/test_main_spread_ws_integration.py`

- [ ] **Step 1: Add a failing unit test for top-candidate membership**

```python
def test_warm_pool_tracks_top_candidates_by_abs_spread():
    pool = SpreadWarmPool(max_symbols=3)
    pool.update_candidates([
        {"canonical_symbol": "BTCUSDT", "display_abs_spread_pct": 2.4},
        {"canonical_symbol": "ETHUSDT", "display_abs_spread_pct": 1.8},
        {"canonical_symbol": "SOLUSDT", "display_abs_spread_pct": 1.2},
        {"canonical_symbol": "XRPUSDT", "display_abs_spread_pct": 0.7},
    ])
    assert pool.symbols == ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
```

- [ ] **Step 2: Add a failing unit test for selected-symbol pinning**

```python
def test_warm_pool_keeps_selected_symbol_pinned():
    pool = SpreadWarmPool(max_symbols=3)
    pool.set_selected_symbol("XRPUSDT")
    pool.update_candidates([...])
    assert "XRPUSDT" in pool.symbols
```

- [ ] **Step 3: Add a failing integration test for warm seed handoff**

```python
def test_connect_spread_ws_prefers_warm_seed_when_available():
    ...
    assert response.data["quotes"]["binance"]["bid"] == seeded_bid
```

- [ ] **Step 4: Run test suite to verify failures**

Run: `pytest tests/test_spread_warm_pool.py tests/test_main_spread_ws_integration.py -v`
Expected: FAIL because `SpreadWarmPool` and warm handoff do not exist yet

### Task 4: Implement Warm Shortlist Manager and Backend Handoff

**Files:**
- Create: `backend/core/spread_warm_pool.py`
- Modify: `backend/core/spread_monitor.py`
- Modify: `backend/core/spread_live_bridge.py`
- Modify: `backend/main.py`
- Modify: `backend/ws/handlers/spread.py`
- Test: `tests/test_spread_warm_pool.py`
- Test: `tests/test_main_spread_ws_integration.py`

- [ ] **Step 1: Implement `SpreadWarmPool` with bounded shortlist ownership**

Core API should include methods such as:

```python
update_candidates(items: list[dict]) -> None
set_selected_symbol(symbol: str | None) -> None
get_seed_state(symbol: str) -> dict | None
```

Keep it internal and focused: shortlist membership, pinning, warm-state lookup.

- [ ] **Step 2: Let `SpreadMonitor` expose top-candidate input cleanly**

Add a helper like:

```python
async def get_top_live_candidates(self, limit: int) -> list[dict]:
    ...
```

Do not move live `WS` responsibilities into `SpreadMonitor`.

- [ ] **Step 3: Wire `SpreadWarmPool` in `backend/main.py`**

On spread overview refresh or after monitor updates, feed top candidates into the warm pool.
Keep selected symbol pinned when the selected live `WS` symbol changes.

- [ ] **Step 4: Allow `SpreadLiveBridge` to consume warm seed data**

Extend seed behavior so `connect(symbol)` prefers warm shortlist state when available, then falls back to the existing snapshot path.

- [ ] **Step 5: Keep the public contract selected-symbol-only**

Do not emit browser-visible live updates for the whole warm shortlist. Only the selected symbol stays user-visible.

- [ ] **Step 6: Run warm shortlist tests**

Run: `pytest tests/test_spread_warm_pool.py tests/test_main_spread_ws_integration.py -v`
Expected: PASS

### Task 5: Verify Full Spread Latency Regressions

**Files:**
- Modify: `tests/test_frontend_spread_scanner.py`
- Modify: `tests/test_spread_monitor.py`
- Test: `tests/test_spread_warm_pool.py`
- Test: `tests/test_spread_live_bridge.py`
- Test: `tests/test_main_spread_ws_integration.py`
- Test: `tests/test_frontend_spread_scanner.py`
- Test: `tests/test_spread_monitor.py`

- [ ] **Step 1: Add a log or source-contract regression that selected-symbol semantics remain explicit**

Keep a test proving:

```python
assert warm shortlist does not auto-connect universe-wide live WS
assert selected-symbol connect/disconnect contract still exists
```

- [ ] **Step 2: Run focused spread suites**

Run: `pytest tests/test_spread_warm_pool.py tests/test_spread_live_bridge.py tests/test_spread_monitor.py tests/test_main_spread_ws_integration.py tests/test_frontend_spread_scanner.py -v`
Expected: PASS

- [ ] **Step 3: Run wider spread regression sweep**

Run: `pytest tests/test_spread_monitor.py tests/test_main_spread_ws_integration.py tests/test_frontend_spread_scanner.py tests/test_frontend_api_clients.py tests/test_spread_frontend_modules.py tests/test_main_ws_broadcast.py -v`
Expected: PASS

## Stop Conditions

Stop and reassess if:

- faster poll cadence causes unacceptable exchange load or test instability
- frontend live activation order cannot be changed without breaking chart/details assumptions
- warm shortlist starts growing into a parallel full-market live engine instead of a bounded handoff layer
- selected-symbol-only semantics are threatened by warm-pool wiring

## Completion Criteria

The implementation is complete when:

- `SpreadMonitor` default cadence is materially faster than `10s`
- selected-symbol live `WS` is started before `details/chart` on manual selection
- `SpreadLiveBridge` publishes faster than the old `200ms` default
- a bounded warm shortlist exists for top live candidates
- selected symbols are promoted from warm state without a full cold start
- no universe-wide live `WS` startup is introduced
- focused and wider spread regression suites pass
