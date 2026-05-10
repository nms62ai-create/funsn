# Modular Monolith Refactor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Refactor the existing monolith so new backend, frontend, strategy, exchange, and UI features can be added through stable contracts and focused modules without repeatedly touching the highest-risk files.

**Architecture:** Keep the application as one `aiohttp` + WebSocket monolith, but move from an implicit, global-state-heavy structure to explicit seams: `app_context`, `ws router`, domain-specific handlers, transport contracts, domain API clients, and focused spread frontend modules. Iteration 1 is behavior-preserving and stabilizes entry points; iteration 2 reduces the spread frontend change surface and adds boundary tests.

**Tech Stack:** Python 3.11+, `aiohttp`, `asyncio`, SQLite, vanilla JavaScript, WebSocket, `pytest`

---

## File Structure

### Backend files to create

- `backend/app_context.py`
  Runtime dependency container for `db`, `auth`, `funding_monitor`, `task_manager`, `spread_monitor`, `spread_chart_service`, `spread_live_bridge`, `notifier`, `exchanges`, and shared callbacks.
- `backend/ws/__init__.py`
  Package marker for `ws` modules.
- `backend/ws/router.py`
  Central dispatcher from `message_type` to domain handler with shared reply/error framing.
- `backend/ws/contracts/__init__.py`
  Package marker for transport contract helpers.
- `backend/ws/contracts/common.py`
  Shared response helpers and error payload builders.
- `backend/ws/contracts/funding.py`
  Canonical payload builders for funding responses.
- `backend/ws/contracts/trading.py`
  Canonical payload builders for task creation, task status, and active tasks responses.
- `backend/ws/contracts/spread.py`
  Canonical payload builders for spread overview, chart, symbol details, and live bridge responses.
- `backend/ws/contracts/settings.py`
  Canonical payload builders for exchange-status and settings-related responses.
- `backend/ws/contracts/history.py`
  Canonical payload builders for history and logs responses.
- `backend/ws/handlers/__init__.py`
  Package marker for handler modules.
- `backend/ws/handlers/funding.py`
  Thin handlers for `get_funding`, `set_threshold`, `refresh_funding`.
- `backend/ws/handlers/trading.py`
  Thin handlers for task creation/start/stop/emergency actions and active task queries.
- `backend/ws/handlers/spread.py`
  Thin handlers for spread overview, scanner control, chart requests, symbol details, and live WS connect/disconnect.
- `backend/ws/handlers/settings.py`
  Thin handlers for API keys, exchange status, Telegram settings, password change, and other settings actions.
- `backend/ws/handlers/history.py`
  Thin handlers for `get_history` and `get_logs`.
- `frontend/js/api/funding-api.js`
  Domain client for funding requests and response mapping.
- `frontend/js/api/trading-api.js`
  Domain client for trading requests and response mapping.
- `frontend/js/api/spread-api.js`
  Domain client for spread requests and response mapping.
- `frontend/js/api/settings-api.js`
  Domain client for settings requests and response mapping.
- `frontend/js/api/history-api.js`
  Domain client for history/log requests and response mapping.
- `frontend/js/spread/spread-state.js`
  Encapsulated spread tab state.
- `frontend/js/spread/spread-data.js`
  Data-loading orchestration for overview, chart, and symbol details.
- `frontend/js/spread/spread-chart-controller.js`
  Coordination between spread state and `spread-chart.js`.
- `frontend/js/spread/spread-view.js`
  DOM update helpers for the spread tab.

### Backend files to modify

- `backend/main.py`
  Shrink to composition root, app lifecycle, HTTP routes, WS endpoint integration, and callback wiring.

### Frontend files to modify

- `frontend/js/ws.js`
  Keep as transport only and expose helpers used by domain API clients.
- `frontend/js/app.js`
  Wire tabs through domain clients if needed after frontend extraction.
- `frontend/js/funding.js`
  Move raw transport calls into `funding-api.js`.
- `frontend/js/trading.js`
  Move raw transport calls into `trading-api.js`.
- `frontend/js/history.js`
  Move raw transport calls into `history-api.js`.
- `frontend/js/settings.js`
  Move raw transport calls into `settings-api.js`.
- `frontend/js/spread-scanner.js`
  First consume `spread-api.js`, then split into spread-focused modules in iteration 2.
- `frontend/js/spread-chart.js`
  Keep chart rendering focused and receive state/orchestration from `spread-chart-controller.js`.

### Test files to create

- `tests/test_ws_router.py`
  Unit tests for message dispatch, reply framing, and error behavior.
- `tests/test_ws_contracts.py`
  Contract-shape tests for shared backend response builders.
- `tests/test_frontend_api_clients.py`
  Source-contract tests proving tab modules use domain API clients instead of raw `WS.send(...)`.
- `tests/test_spread_frontend_modules.py`
  Source-structure tests for split spread frontend modules.

### Test files to modify

- `tests/test_main_ws_broadcast.py`
  Keep broadcast behavior covered while reducing `main.py`.
- `tests/test_main_spread_ws_integration.py`
  Keep spread live-WS behavior stable while routing moves.
- `tests/test_main_settings_security.py`
  Keep settings flows stable through handler extraction.
- `tests/test_main_bybit_integration.py`
  Keep bootstrap wiring stable after context extraction.
- `tests/test_frontend_spread_scanner.py`
  Adjust source-contract assertions to the new API/module split while preserving behavior invariants.

## Implementation Notes

- Iteration 1 must be behavior-preserving. Do not change trading formulas, spread formulas, or live-vs-scan semantics during structural extraction.
- Prefer creating the new `ws` and frontend `api` layers alongside existing code, then migrate one slice at a time.
- Keep `Liquidity Catch` isolated. Do not fold LC behavior into generic trading handlers beyond transport extraction.
- When moving logic, preserve current message names and payload fields unless a test and both sides are updated together.
- Run the smallest relevant tests first, then the broader integration set.

## Commands Reference

- Focused backend transport tests:
  - `pytest tests/test_ws_router.py tests/test_ws_contracts.py tests/test_main_ws_broadcast.py -v`
- Focused spread integration tests:
  - `pytest tests/test_main_spread_ws_integration.py tests/test_spread_live_bridge.py tests/test_frontend_spread_scanner.py -v`
- Focused settings/history tests:
  - `pytest tests/test_main_settings_security.py tests/test_main_bybit_integration.py -v`
- Wider regression sweep:
  - `pytest tests/test_main_ws_broadcast.py tests/test_main_spread_ws_integration.py tests/test_main_settings_security.py tests/test_frontend_spread_scanner.py tests/test_task_manager.py tests/test_spread_monitor.py -v`

### Task 1: Lock Current Transport and Composition Behavior

**Files:**
- Create: `tests/test_ws_router.py`
- Create: `tests/test_ws_contracts.py`
- Modify: `tests/test_main_ws_broadcast.py`
- Modify: `tests/test_main_spread_ws_integration.py`
- Modify: `tests/test_main_settings_security.py`

- [ ] **Step 1: Write the failing router dispatch test**

```python
from backend.ws.router import WsRouter


async def test_router_dispatches_by_message_type():
    called = {}

    async def handler(ctx, ws, data, reply):
        called["data"] = data
        await reply("ok", {"value": 1})

    router = WsRouter({"ping": handler})
    response = await router.handle_message(ctx=None, ws=None, raw_message='{"type":"ping","data":{"x":1}}')

    assert response == {"type": "ok", "data": {"value": 1}}
    assert called["data"] == {"x": 1}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_ws_router.py::test_router_dispatches_by_message_type -v`
Expected: FAIL with import or attribute error because `backend.ws.router` does not exist yet

- [ ] **Step 3: Write the failing contract-shape tests for funding and spread overview payloads**

```python
from backend.ws.contracts.funding import build_funding_update_payload
from backend.ws.contracts.spread import build_spread_overview_payload


def test_build_funding_update_payload_keeps_rates_and_threshold():
    payload = build_funding_update_payload([{"symbol": "BTCUSDT"}], -0.004)
    assert payload == {"rates": [{"symbol": "BTCUSDT"}], "threshold": -0.004}


def test_build_spread_overview_payload_keeps_current_field_names():
    payload = build_spread_overview_payload(
        qualified_items=[{"symbol": "BTCUSDT"}],
        live_items=[{"symbol": "BTCUSDT"}],
        threshold_pct=0.25,
        scanner_started=True,
        live_ws={"connection_state": "Disconnected"},
    )
    assert payload["qualified_items"] == [{"symbol": "BTCUSDT"}]
    assert payload["live_items"] == [{"symbol": "BTCUSDT"}]
    assert payload["threshold_pct"] == 0.25
```

- [ ] **Step 4: Run tests to verify they fail**

Run: `pytest tests/test_ws_contracts.py -v`
Expected: FAIL because contract helper modules do not exist yet

- [ ] **Step 5: Extend existing integration tests to pin current message names**

```python
def test_main_ws_layer_still_uses_existing_spread_message_names():
    assert "connect_spread_ws" in source
    assert "disconnect_spread_ws" in source
    assert "get_spread_chart" in source
```

- [ ] **Step 6: Run the focused baseline suite**

Run: `pytest tests/test_main_ws_broadcast.py tests/test_main_spread_ws_integration.py tests/test_main_settings_security.py -v`
Expected: PASS on existing tests plus FAIL on new router/contracts tests

- [ ] **Step 7: Commit**

```bash
git add tests/test_ws_router.py tests/test_ws_contracts.py tests/test_main_ws_broadcast.py tests/test_main_spread_ws_integration.py tests/test_main_settings_security.py
git commit -m "test: pin ws router and contract behavior"
```

### Task 2: Introduce `app_context` and Router Skeleton Without Changing Behavior

**Files:**
- Create: `backend/app_context.py`
- Create: `backend/ws/__init__.py`
- Create: `backend/ws/router.py`
- Create: `backend/ws/contracts/__init__.py`
- Create: `backend/ws/contracts/common.py`
- Modify: `backend/main.py`
- Test: `tests/test_ws_router.py`
- Test: `tests/test_main_bybit_integration.py`

- [ ] **Step 1: Write the failing test for `app_context` shape**

```python
from backend.app_context import AppContext


def test_app_context_holds_core_runtime_dependencies():
    ctx = AppContext(db="db", task_manager="tm", exchanges={"binance": object()})
    assert ctx.db == "db"
    assert ctx.task_manager == "tm"
    assert "binance" in ctx.exchanges
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_ws_router.py::test_app_context_holds_core_runtime_dependencies -v`
Expected: FAIL because `backend.app_context` does not exist yet

- [ ] **Step 3: Implement `AppContext` and `WsRouter` minimum structure**

```python
from dataclasses import dataclass, field


@dataclass
class AppContext:
    db: object | None = None
    auth: object | None = None
    funding_monitor: object | None = None
    task_manager: object | None = None
    spread_monitor: object | None = None
    spread_chart_service: object | None = None
    spread_live_bridge: object | None = None
    notifier: object | None = None
    exchanges: dict = field(default_factory=dict)
```

```python
class WsRouter:
    def __init__(self, routes):
        self._routes = routes
```

- [ ] **Step 4: Wire `AppContext` into startup without removing existing callbacks**

```python
app["context"] = AppContext(
    db=db,
    auth=auth,
    funding_monitor=funding_monitor,
    task_manager=task_manager,
    spread_monitor=spread_monitor,
    spread_chart_service=spread_chart_service,
    spread_live_bridge=spread_live_bridge,
    notifier=notifier,
    exchanges=exchanges,
)
```

- [ ] **Step 5: Run focused tests**

Run: `pytest tests/test_ws_router.py tests/test_main_bybit_integration.py tests/test_main_ws_broadcast.py -v`
Expected: PASS for `AppContext` and router skeleton tests, no integration regressions

- [ ] **Step 6: Commit**

```bash
git add backend/app_context.py backend/ws/__init__.py backend/ws/router.py backend/ws/contracts/__init__.py backend/ws/contracts/common.py backend/main.py tests/test_ws_router.py tests/test_main_bybit_integration.py
git commit -m "refactor: add app context and ws router skeleton"
```

### Task 3: Extract Funding, History, and Settings Handlers With Contract Builders

**Files:**
- Create: `backend/ws/contracts/funding.py`
- Create: `backend/ws/contracts/history.py`
- Create: `backend/ws/contracts/settings.py`
- Create: `backend/ws/handlers/__init__.py`
- Create: `backend/ws/handlers/funding.py`
- Create: `backend/ws/handlers/history.py`
- Create: `backend/ws/handlers/settings.py`
- Modify: `backend/ws/router.py`
- Modify: `backend/main.py`
- Test: `tests/test_ws_contracts.py`
- Test: `tests/test_main_settings_security.py`

- [ ] **Step 1: Write failing tests for funding/history/settings contract builders**

```python
def test_build_history_payload_preserves_trade_rows_and_total():
    payload = build_history_payload([{"id": "1"}], 1)
    assert payload == {"trades": [{"id": "1"}], "total": 1}


def test_build_exchange_status_payload_uses_connections_and_api_keys():
    payload = build_exchange_status_payload({"binance": True}, {"binance": {"has_keys": True}})
    assert payload["connections"]["binance"] is True
    assert payload["api_keys"]["binance"]["has_keys"] is True
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_ws_contracts.py -v`
Expected: FAIL for missing contract helpers

- [ ] **Step 3: Implement funding/history/settings contract helpers**

```python
def build_funding_update_payload(rates, threshold):
    return {"rates": rates, "threshold": threshold}


def build_history_payload(trades, total):
    return {"trades": trades, "total": total}
```

- [ ] **Step 4: Move funding/history/settings `match` branches into thin handlers**

```python
async def handle_get_history(ctx, ws, data, reply):
    trades = await ctx.db.get_trades(limit=limit, offset=offset)
    total = await ctx.db.get_trade_count()
    await reply("history", build_history_payload(trades, total))
```

- [ ] **Step 5: Register the handlers in `WsRouter` and call the router from `handle_ws_message`**

Run: `pytest tests/test_ws_router.py tests/test_ws_contracts.py tests/test_main_settings_security.py tests/test_main_ws_broadcast.py -v`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add backend/ws/contracts/funding.py backend/ws/contracts/history.py backend/ws/contracts/settings.py backend/ws/handlers/__init__.py backend/ws/handlers/funding.py backend/ws/handlers/history.py backend/ws/handlers/settings.py backend/ws/router.py backend/main.py tests/test_ws_contracts.py tests/test_main_settings_security.py
git commit -m "refactor: extract funding history and settings ws handlers"
```

### Task 4: Extract Trading and Spread Handlers Without Changing Domain Semantics

**Files:**
- Create: `backend/ws/contracts/trading.py`
- Create: `backend/ws/contracts/spread.py`
- Create: `backend/ws/handlers/trading.py`
- Create: `backend/ws/handlers/spread.py`
- Modify: `backend/ws/router.py`
- Modify: `backend/main.py`
- Test: `tests/test_ws_contracts.py`
- Test: `tests/test_main_spread_ws_integration.py`
- Test: `tests/test_task_manager.py`

- [ ] **Step 1: Write failing tests for trading and spread payload builders**

```python
def test_build_active_tasks_payload_uses_tasks_key():
    payload = build_active_tasks_payload([{"id": "abc"}])
    assert payload == {"tasks": [{"id": "abc"}]}


def test_build_spread_overview_payload_keeps_legacy_items_alias():
    payload = build_spread_overview_payload(
        qualified_items=[{"symbol": "BTCUSDT"}],
        live_items=[],
        threshold_pct=0.2,
        scanner_started=False,
        live_ws={"connection_state": "Disconnected"},
    )
    assert payload["items"] == [{"symbol": "BTCUSDT"}]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_ws_contracts.py::test_build_active_tasks_payload_uses_tasks_key tests/test_ws_contracts.py::test_build_spread_overview_payload_keeps_legacy_items_alias -v`
Expected: FAIL

- [ ] **Step 3: Implement trading and spread contract helpers**

```python
def build_active_tasks_payload(tasks):
    return {"tasks": tasks}


def build_spread_overview_payload(*, qualified_items, live_items, threshold_pct, scanner_started, live_ws):
    return {
        "items": qualified_items,
        "qualified_items": qualified_items,
        "live_items": live_items,
        "threshold_pct": threshold_pct,
        "scanner_started": scanner_started,
        "live_ws": live_ws,
    }
```

- [ ] **Step 4: Extract trading and spread handlers one message family at a time**

```python
async def handle_get_active_tasks(ctx, ws, data, reply):
    await reply("active_tasks", build_active_tasks_payload(ctx.task_manager.get_active_tasks()))
```

```python
async def handle_get_spread_overview(ctx, ws, data, reply):
    payload = await build_runtime_spread_overview_payload(ctx)
    await reply("spread_overview", payload)
```

- [ ] **Step 5: Keep T0 parsing, spread monitor lifecycle, and live bridge wiring behavior identical**

Run: `pytest tests/test_main_spread_ws_integration.py tests/test_task_manager.py tests/test_ws_contracts.py -v`
Expected: PASS

- [ ] **Step 6: Run a wider backend regression sweep**

Run: `pytest tests/test_main_ws_broadcast.py tests/test_main_spread_ws_integration.py tests/test_main_settings_security.py tests/test_task_manager.py tests/test_spread_monitor.py -v`
Expected: PASS

- [ ] **Step 7: Commit**

```bash
git add backend/ws/contracts/trading.py backend/ws/contracts/spread.py backend/ws/handlers/trading.py backend/ws/handlers/spread.py backend/ws/router.py backend/main.py tests/test_ws_contracts.py tests/test_main_spread_ws_integration.py tests/test_task_manager.py
git commit -m "refactor: extract trading and spread ws handlers"
```

### Task 5: Introduce Frontend Domain API Clients and Remove Raw Transport From Tabs

**Files:**
- Create: `frontend/js/api/funding-api.js`
- Create: `frontend/js/api/trading-api.js`
- Create: `frontend/js/api/spread-api.js`
- Create: `frontend/js/api/settings-api.js`
- Create: `frontend/js/api/history-api.js`
- Modify: `frontend/js/ws.js`
- Modify: `frontend/js/funding.js`
- Modify: `frontend/js/trading.js`
- Modify: `frontend/js/history.js`
- Modify: `frontend/js/settings.js`
- Modify: `frontend/js/spread-scanner.js`
- Modify: `frontend/index.html`
- Create: `tests/test_frontend_api_clients.py`
- Modify: `tests/test_frontend_spread_scanner.py`

- [ ] **Step 1: Write the failing source-contract tests for API client usage**

```python
def test_spread_scanner_uses_spread_api_client():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")
    assert "SpreadApi." in js
    assert 'WS.send("get_spread_overview"' not in js
```

```python
def test_trading_tab_uses_trading_api_client():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")
    assert "TradingApi." in js
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_frontend_api_clients.py tests/test_frontend_spread_scanner.py -v`
Expected: FAIL because API client files and references do not exist yet

- [ ] **Step 3: Implement transport-only helpers in `ws.js`**

```javascript
const WS = {
  request(type, data = {}) {
    return this.send(type, data);
  },
};
```

- [ ] **Step 4: Implement domain API clients**

```javascript
const SpreadApi = {
  getOverview() {
    return WS.request("get_spread_overview");
  },
  getChart(payload) {
    return WS.request("get_spread_chart", payload);
  },
};
```

- [ ] **Step 5: Replace raw transport calls inside tab modules**

Run: `pytest tests/test_frontend_api_clients.py tests/test_frontend_spread_scanner.py tests/test_frontend_bybit_support.py -v`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add frontend/js/api/funding-api.js frontend/js/api/trading-api.js frontend/js/api/spread-api.js frontend/js/api/settings-api.js frontend/js/api/history-api.js frontend/js/ws.js frontend/js/funding.js frontend/js/trading.js frontend/js/history.js frontend/js/settings.js frontend/js/spread-scanner.js frontend/index.html tests/test_frontend_api_clients.py tests/test_frontend_spread_scanner.py
git commit -m "refactor: add frontend domain api clients"
```

### Task 6: Split Spread Scanner Into Focused Modules

**Files:**
- Create: `frontend/js/spread/spread-state.js`
- Create: `frontend/js/spread/spread-data.js`
- Create: `frontend/js/spread/spread-chart-controller.js`
- Create: `frontend/js/spread/spread-view.js`
- Modify: `frontend/js/spread-scanner.js`
- Modify: `frontend/js/spread-chart.js`
- Modify: `frontend/index.html`
- Create: `tests/test_spread_frontend_modules.py`
- Modify: `tests/test_frontend_spread_scanner.py`

- [ ] **Step 1: Write the failing module-structure tests**

```python
def test_spread_modules_exist_for_state_data_chart_and_view():
    assert (ROOT / "frontend" / "js" / "spread" / "spread-state.js").exists()
    assert (ROOT / "frontend" / "js" / "spread" / "spread-data.js").exists()
    assert (ROOT / "frontend" / "js" / "spread" / "spread-chart-controller.js").exists()
    assert (ROOT / "frontend" / "js" / "spread" / "spread-view.js").exists()
```

```python
def test_spread_scanner_delegates_to_split_modules():
    js = (ROOT / "frontend" / "js" / "spread-scanner.js").read_text(encoding="utf-8")
    assert "SpreadState" in js
    assert "SpreadData" in js
    assert "SpreadChartController" in js
    assert "SpreadView" in js
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_spread_frontend_modules.py tests/test_frontend_spread_scanner.py -v`
Expected: FAIL because the split modules do not exist yet

- [ ] **Step 3: Move state and data-loading logic first**

```javascript
const SpreadState = {
  selectedSymbol: null,
  chartRangeKey: "1h",
  isChartLive: false,
};
```

```javascript
const SpreadData = {
  async loadOverview() {
    return SpreadApi.getOverview();
  },
};
```

- [ ] **Step 4: Move chart orchestration and DOM helpers without changing chart semantics**

Run: `pytest tests/test_spread_frontend_modules.py tests/test_frontend_spread_scanner.py tests/test_main_spread_ws_integration.py -v`
Expected: PASS with existing `Raw Spread` vs `Tradeable Spread` invariants still present in source/tests

- [ ] **Step 5: Commit**

```bash
git add frontend/js/spread/spread-state.js frontend/js/spread/spread-data.js frontend/js/spread/spread-chart-controller.js frontend/js/spread/spread-view.js frontend/js/spread-scanner.js frontend/js/spread-chart.js frontend/index.html tests/test_spread_frontend_modules.py tests/test_frontend_spread_scanner.py
git commit -m "refactor: split spread scanner into focused modules"
```

### Task 7: Add Boundary Regression Tests for the New Extension Seams

**Files:**
- Modify: `tests/test_ws_router.py`
- Modify: `tests/test_ws_contracts.py`
- Modify: `tests/test_frontend_api_clients.py`
- Modify: `tests/test_spread_frontend_modules.py`
- Modify: `tests/test_main_spread_ws_integration.py`

- [ ] **Step 1: Add router-level error path test**

```python
async def test_router_returns_error_for_unknown_message_type():
    router = WsRouter({})
    response = await router.handle_message(ctx=None, ws=None, raw_message='{"type":"unknown","data":{}}')
    assert response["type"] == "error"
```

- [ ] **Step 2: Add contract test for legacy alias preservation**

```python
def test_spread_overview_contract_keeps_items_alias_for_existing_ui():
    payload = build_spread_overview_payload(
        qualified_items=[{"symbol": "ETHUSDT"}],
        live_items=[],
        threshold_pct=0.3,
        scanner_started=True,
        live_ws={"connection_state": "Connected"},
    )
    assert payload["items"] == payload["qualified_items"]
```

- [ ] **Step 3: Add frontend tests proving tabs call API clients and spread scanner delegates to split modules**

Run: `pytest tests/test_ws_router.py tests/test_ws_contracts.py tests/test_frontend_api_clients.py tests/test_spread_frontend_modules.py -v`
Expected: PASS

- [ ] **Step 4: Add focused integration assertion for selected-symbol-only live WS behavior**

Run: `pytest tests/test_main_spread_ws_integration.py tests/test_spread_live_bridge.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add tests/test_ws_router.py tests/test_ws_contracts.py tests/test_frontend_api_clients.py tests/test_spread_frontend_modules.py tests/test_main_spread_ws_integration.py
git commit -m "test: add boundary regression coverage for modular seams"
```

### Task 8: Final Cleanup, Documentation Sync, and Regression Sweep

**Files:**
- Modify: `backend/main.py`
- Modify: `README.md`
- Modify: `docs/superpowers/specs/2026-04-17-modular-monolith-refactor-design.md`
- Modify: `docs/superpowers/plans/2026-04-17-modular-monolith-refactor.md`

- [ ] **Step 1: Remove dead routing code from `main.py` once handlers are fully wired**

```python
async def handle_ws_message(ws, msg_data):
    return await app["ws_router"].handle_message(ctx=app["context"], ws=ws, raw_message=msg_data)
```

- [ ] **Step 2: Update docs to reflect the new extension path**

```markdown
New backend WS work should go through `backend/ws/contracts`, `backend/ws/handlers`, and `backend/ws/router.py`.
New frontend tab work should go through `frontend/js/api` and feature-specific modules.
```

- [ ] **Step 3: Run the wider regression suite**

Run: `pytest tests/test_main_ws_broadcast.py tests/test_main_spread_ws_integration.py tests/test_main_settings_security.py tests/test_frontend_spread_scanner.py tests/test_frontend_api_clients.py tests/test_spread_frontend_modules.py tests/test_task_manager.py tests/test_spread_monitor.py tests/test_spread_live_bridge.py -v`
Expected: PASS

- [ ] **Step 4: Run a full suite if time permits**

Run: `pytest tests -v`
Expected: PASS or a short list of unrelated pre-existing failures documented before merge

- [ ] **Step 5: Commit**

```bash
git add backend/main.py README.md docs/superpowers/specs/2026-04-17-modular-monolith-refactor-design.md docs/superpowers/plans/2026-04-17-modular-monolith-refactor.md
git commit -m "docs: finalize modular monolith refactor plan and wiring notes"
```

## Execution Order

1. Complete tasks 1-4 to finish iteration 1.
2. Verify the app still behaves the same from the transport boundary.
3. Complete tasks 5-7 to finish iteration 2.
4. Complete task 8 only after both iterations are green.

## Stop Conditions

Stop and ask for human review if any of the following happens:

- spread live mode loses the `Raw Spread` vs `Tradeable Spread` mode distinction;
- selected-symbol-only live `WS` behavior starts expanding to multiple symbols;
- task creation semantics around `T0` parsing change unintentionally;
- the refactor requires changing exchange adapter contracts instead of transport boundaries;
- the suite reveals broad existing failures unrelated to the current extraction.
