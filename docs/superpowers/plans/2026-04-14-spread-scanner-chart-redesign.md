# Spread Scanner Chart Redesign Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the current `Spread Scanner` SVG chart with a real interactive two-pane chart backed by on-demand historical backfill, local candle caching, and a browser-side `Apache ECharts` renderer.

**Architecture:** Keep `SpreadMonitor` focused on live scanner overview and threshold tracking, and add a separate chart contour for historical exchange candles, cache coverage checks, backfill orchestration, derived spread analytics, and frontend-ready chart payloads. On the frontend, replace the current chart stub with an `ECharts` controller that supports linked panes, zoom/pan, `Live` versus historical mode, and separate `resolution` and `range` controls.

**Tech Stack:** Python 3.11+, asyncio, aiohttp, SQLite/aiosqlite, Vanilla JS, Apache ECharts, WebSocket, CSS

---

### Task 1: Lock chart request contract and test scaffold

**Files:**
- Create: `tests/test_spread_chart_service.py`
- Modify: `tests/test_main_spread_ws_integration.py`
- Modify: `tests/test_frontend_spread_scanner.py`
- Reference: `docs/superpowers/specs/2026-04-14-spread-scanner-chart-redesign.md`

- [ ] **Step 1: Write failing backend tests for the new chart payload shape**

```python
async def test_chart_payload_contains_prices_spread_and_std_bands():
    payload = await service.get_chart("BTCUSDT", resolution="5m", range_key="1d")
    assert "series" in payload
    assert "prices" in payload["series"]
    assert "spread" in payload["series"]
    assert "std_bands" in payload["series"]["spread"]
```

- [ ] **Step 2: Write failing WebSocket tests for `get_spread_chart`**

```python
async def test_ws_get_spread_chart_returns_chart_payload():
    await handle_ws_message(ws, json.dumps({
        "type": "get_spread_chart",
        "data": {"canonical_symbol": "BTCUSDT", "resolution": "5m", "range": "1d"},
    }))
    assert ws.sent_json[-1]["type"] == "spread_chart_response"
```

- [ ] **Step 3: Write failing frontend assertions for new controls**

```python
def test_spread_scanner_has_resolution_range_and_jump_controls():
    html = Path("frontend/index.html").read_text(encoding="utf-8")
    assert 'id="spreadResolutionSelect"' in html
    assert 'id="spreadRangeSelect"' in html
    assert 'id="btnSpreadJumpToNow"' in html
```

- [ ] **Step 4: Run the targeted tests to verify failures**

Run: `python -m pytest tests/test_spread_chart_service.py tests/test_main_spread_ws_integration.py tests/test_frontend_spread_scanner.py -v`

Expected: FAIL because the chart contract, WS request, and UI controls do not exist yet.

- [ ] **Step 5: Freeze field names used throughout the redesign**

Use these request fields:
- `canonical_symbol`
- `resolution`
- `range`
- optional `from_ts`
- optional `to_ts`

Use these top-level response fields:
- `canonical_symbol`
- `resolution`
- `range`
- `window`
- `live_state`
- `series`
- `stats`
- `warnings`

### Task 2: Add exchange-native chart cache tables and repository methods

**Files:**
- Modify: `backend/storage/database.py`
- Modify: `backend/storage/spread_models.py`
- Modify: `backend/storage/spread_repository.py`
- Create: `tests/test_spread_chart_repository.py`
- Reference: `backend/storage/spread_models.py`

- [ ] **Step 1: Write failing repository tests for cached exchange candles**

```python
async def test_upsert_and_read_chart_exchange_candles():
    await repo.upsert_exchange_candles([candle])
    rows = await repo.get_exchange_candles(
        exchange="binance",
        symbol="BTCUSDT",
        resolution="5m",
        start_ts=start,
        end_ts=end,
    )
    assert len(rows) == 1
```

- [ ] **Step 2: Add a model for exchange-native chart candles**

```python
@dataclass
class SpreadExchangeCandle:
    exchange: str
    symbol: str
    resolution: str
    bucket_start_ts: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float | None = None
    fetched_at: datetime | None = None
```

- [ ] **Step 3: Extend SQLite schema with a new chart cache table**

Required table:
- `spread_exchange_candles`

Required primary key:
- `(exchange, symbol, resolution, bucket_start_ts)`

Minimum columns:
- `exchange`
- `symbol`
- `resolution`
- `bucket_start_ts`
- `open`
- `high`
- `low`
- `close`
- `volume`
- `fetched_at`
- `updated_at`

- [ ] **Step 4: Implement repository methods**

Implement:
- `upsert_exchange_candles(candles)`
- `get_exchange_candles(exchange, symbol, resolution, start_ts, end_ts)`
- `get_exchange_candle_coverage(exchange, symbol, resolution, start_ts, end_ts)`

- [ ] **Step 5: Run repository tests**

Run: `python -m pytest tests/test_spread_chart_repository.py -v`

Expected: PASS

### Task 3: Add historical candle providers for Binance and Bybit

**Files:**
- Create: `backend/core/exchanges/spread_history_provider_base.py`
- Create: `backend/core/exchanges/binance_spread_history_provider.py`
- Create: `backend/core/exchanges/bybit_spread_history_provider.py`
- Modify: `backend/core/exchanges/binance.py`
- Modify: `backend/core/exchanges/bybit.py`
- Modify: `backend/core/exchanges/__init__.py`
- Create: `tests/test_spread_history_providers.py`

- [ ] **Step 1: Write failing tests for Binance and Bybit historical candle normalization**

```python
async def test_binance_history_provider_returns_normalized_candles():
    candles = await provider.fetch_candles("BTCUSDT", "5m", start_ts, end_ts)
    assert candles[0].exchange == "binance"
    assert candles[0].resolution == "5m"
```

- [ ] **Step 2: Add adapter-level helper methods only if missing**

For Binance add a method shaped like:

```python
async def get_klines(self, symbol: str, interval: str, start_time_ms: int, end_time_ms: int | None = None, limit: int = 1000) -> list[dict]:
    ...
```

For Bybit add a method shaped like:

```python
async def get_kline_history(self, symbol: str, interval: str, start_time_ms: int, end_time_ms: int | None = None, limit: int = 1000) -> list[dict]:
    ...
```

- [ ] **Step 3: Implement provider abstraction**

Required interface:
- `fetch_candles(symbol, resolution, start_ts, end_ts) -> list[SpreadExchangeCandle]`

- [ ] **Step 4: Normalize all timestamps to UTC bucket opens**

Do not leak exchange-native response shapes above the provider boundary.

- [ ] **Step 5: Run provider tests**

Run: `python -m pytest tests/test_spread_history_providers.py -v`

Expected: PASS

### Task 4: Add chart alignment and analytics service

**Files:**
- Create: `backend/core/spread_chart_service.py`
- Create: `tests/test_spread_chart_service.py`
- Modify: `backend/storage/spread_repository.py`
- Reference: `backend/core/spread_metrics.py`
- Reference: `backend/core/spread_monitor.py`

- [ ] **Step 1: Write failing service tests for cache hit, partial backfill, and derived series**

```python
async def test_service_backfills_only_missing_ranges():
    payload = await service.get_chart("BTCUSDT", resolution="5m", range_key="1d")
    assert payload["window"]["source"] in {"cache", "mixed"}
```

- [ ] **Step 2: Implement range and resolution helpers**

Use a single source of truth:

```python
SUPPORTED_CHART_RESOLUTIONS = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600}
SUPPORTED_CHART_RANGES = {"1h": 3600, "4h": 14400, "12h": 43200, "1d": 86400, "3d": 259200, "7d": 604800}
```

- [ ] **Step 3: Implement cache coverage and gap planning**

Required behavior:
- read cached candles for both exchanges
- detect missing intervals within requested window
- fetch only missing intervals
- write fetched candles into cache
- reload unified window from cache

- [ ] **Step 4: Implement aligned chart series assembly**

For each aligned timestamp produce:
- `binance_close`
- `bybit_close`
- `raw_spread_pct`
- `exec_lb_sb_pct`
- `exec_lby_sbn_pct`

- [ ] **Step 5: Implement rolling analytics**

Compute in backend:
- rolling mean of `raw_spread_pct`
- rolling standard deviation
- `z_score`
- `+1σ`
- `-1σ`
- `+2σ`
- `-2σ`

Keep the window simple and deterministic for v1, for example:

```python
ROLLING_STD_LOOKBACK = 50
```

- [ ] **Step 6: Assemble one frontend-ready payload**

Example shape:

```python
{
    "canonical_symbol": "BTCUSDT",
    "resolution": "5m",
    "range": "1d",
    "window": {"from_ts": "...", "to_ts": "...", "source": "mixed"},
    "live_state": {"is_live": True, "can_jump_to_now": False},
    "series": {
        "prices": {"binance": [...], "bybit": [...]},
        "spread": {
            "raw": [...],
            "exec_lb_sb": [...],
            "exec_lby_sbn": [...],
            "z_score": [...],
            "std_bands": {"pos_1": [...], "neg_1": [...], "pos_2": [...], "neg_2": [...]},
        },
    },
    "stats": {...},
    "warnings": [],
}
```

- [ ] **Step 7: Run service tests**

Run: `python -m pytest tests/test_spread_chart_service.py -v`

Expected: PASS

### Task 5: Integrate chart service into app startup and WebSocket gateway

**Files:**
- Modify: `backend/main.py`
- Modify: `backend/config.py`
- Modify: `tests/test_main_spread_ws_integration.py`
- Modify: `tests/test_main_ws_broadcast.py`

- [ ] **Step 1: Write failing integration tests for chart service wiring**

```python
async def test_get_spread_chart_uses_chart_service():
    await handle_ws_message(ws, json.dumps({
        "type": "get_spread_chart",
        "data": {"canonical_symbol": "BTCUSDT", "resolution": "5m", "range": "1d"},
    }))
    assert ws.sent_json[-1]["type"] == "spread_chart_response"
```

- [ ] **Step 2: Add startup wiring**

Construct one `SpreadChartService` in `on_startup()` with:
- `SpreadRepository`
- `BinanceSpreadHistoryProvider`
- `BybitSpreadHistoryProvider`
- access to symbol mapping from the existing spread contour

- [ ] **Step 3: Add `get_spread_chart` message handling**

Request:
- validate `resolution`
- validate `range`
- pass through optional `from_ts/to_ts`

Response:
- `spread_chart_response`

- [ ] **Step 4: Keep existing `get_spread_history` temporarily**

Do not delete it in the first slice. The frontend will stop relying on it for the main chart, but keeping it avoids widening the blast radius.

- [ ] **Step 5: Run integration tests**

Run: `python -m pytest tests/test_main_spread_ws_integration.py tests/test_main_ws_broadcast.py -v`

Expected: PASS

### Task 6: Add ECharts asset loading and new chart shell

**Files:**
- Modify: `frontend/index.html`
- Modify: `frontend/css/style.css`
- Replace: `frontend/js/spread-chart.js`
- Modify: `tests/test_frontend_spread_scanner.py`

- [ ] **Step 1: Write failing frontend tests for the new toolbar and chart shell**

Required control IDs:
- `spreadResolutionSelect`
- `spreadRangeSelect`
- `btnSpreadJumpToNow`
- `btnSpreadTogglePrices`
- `btnSpreadToggleRaw`
- `btnSpreadToggleExec`
- `btnSpreadToggleZScore`
- `btnSpreadToggleStdBands`

- [ ] **Step 2: Load Apache ECharts in the page**

Add one asset include in `frontend/index.html`, preferably via a vendored local file or a clearly documented CDN include if the repo already tolerates external frontend assets.

Preferred structure:
- `frontend/vendor/echarts.min.js`

- [ ] **Step 3: Replace the chart container shell**

Add:
- richer chart toolbar
- chart status row
- live/pause indicator
- `Jump to now` button
- dedicated chart error state area

- [ ] **Step 4: Implement the ECharts controller**

`spread-chart.js` responsibilities:
- `init()`
- `setLoading()`
- `setError()`
- `render(payload, chartState)`
- `setLiveState(isLive)`
- `jumpToNow()`
- attach pan/zoom listeners and notify caller when viewport leaves the right edge

- [ ] **Step 5: Build two linked grids**

Required series groups:
- upper grid: `Binance`, `Bybit`
- lower grid: `raw spread`, `exec` overlays, `z-score` bars, std-band lines

- [ ] **Step 6: Run frontend tests**

Run: `python -m pytest tests/test_frontend_spread_scanner.py -v`

Expected: PASS

### Task 7: Rework `spread-scanner.js` around chart state, not old history calls

**Files:**
- Modify: `frontend/js/spread-scanner.js`
- Modify: `frontend/js/app.js`
- Modify: `tests/test_frontend_spread_scanner.py`

- [ ] **Step 1: Write failing frontend tests for resolution/range state transitions**

```python
def test_spread_scanner_js_tracks_resolution_range_and_live_state():
    js = Path("frontend/js/spread-scanner.js").read_text(encoding="utf-8")
    assert "resolution" in js
    assert "rangeKey" in js
    assert "btnSpreadJumpToNow" in js
```

- [ ] **Step 2: Replace old chart request flow**

The main chart must call:
- `get_spread_chart`

The old `get_spread_history` call should remain only if still needed for legacy analytics, not for rendering the main chart.

- [ ] **Step 3: Add chart UI state**

Track:
- `resolution`
- `rangeKey`
- `chartToggles`
- `isLiveMode`
- `loadedWindow`
- `selectedSymbol`

- [ ] **Step 4: Implement `Live` behavior**

Behavior:
- default `isLiveMode = true`
- user pan/zoom sets `isLiveMode = false`
- `Jump to now` restores right-edge viewport and `isLiveMode = true`
- live refresh updates right edge only when `isLiveMode = true`

- [ ] **Step 5: Keep overview refresh behavior intact**

Do not regress the current live/qualified list.

- [ ] **Step 6: Run frontend tests**

Run: `python -m pytest tests/test_frontend_spread_scanner.py -v`

Expected: PASS

### Task 8: Rework details panel into chart-adjacent stat cards

**Files:**
- Modify: `frontend/index.html`
- Modify: `frontend/css/style.css`
- Modify: `frontend/js/spread-scanner.js`
- Modify: `backend/core/spread_chart_service.py`
- Modify: `tests/test_frontend_spread_scanner.py`

- [ ] **Step 1: Write failing tests for the new details layout**

The panel should still show current values, but `z-score` must no longer exist only as a naked row label under the chart.

- [ ] **Step 2: Return chart-window stats from backend**

Include concise stats for the loaded window:
- latest `raw spread`
- latest `exec LB/SB`
- latest `exec LBy/SBn`
- latest `z-score`
- period min
- period max
- sample count

- [ ] **Step 3: Render compact stat cards**

Cards should prioritize:
- current spread state
- current execution asymmetry
- current z-score summary

Secondary convergence metrics can remain lower-emphasis text until they become more trustworthy.

- [ ] **Step 4: Run frontend tests**

Run: `python -m pytest tests/test_frontend_spread_scanner.py -v`

Expected: PASS

### Task 9: Add runtime-safe lazy backfill while preserving responsiveness

**Files:**
- Modify: `backend/core/spread_chart_service.py`
- Modify: `backend/storage/spread_repository.py`
- Modify: `tests/test_spread_chart_service.py`

- [ ] **Step 1: Write failing tests for bounded backfill behavior**

Required behavior:
- never request more than the selected window plus one minimal alignment buffer
- reject unsupported huge ranges
- reuse cache on repeated identical requests

- [ ] **Step 2: Add guardrails**

Implement:
- max chart window size based on supported `range`
- chunked fetches if exchange APIs require limits
- idempotent upserts

- [ ] **Step 3: Add warning propagation**

If one side returns partial data, include a structured warning in the payload instead of silently masking it.

- [ ] **Step 4: Run service tests**

Run: `python -m pytest tests/test_spread_chart_service.py -v`

Expected: PASS

### Task 10: Verification and runtime smoke

**Files:**
- Modify: `tests/test_spread_chart_service.py`
- Modify: `tests/test_main_spread_ws_integration.py`
- Modify: `tests/test_frontend_spread_scanner.py`
- Reference: `frontend/js/spread-chart.js`
- Reference: `frontend/js/spread-scanner.js`

- [ ] **Step 1: Run the focused redesign test suite**

Run:

```bash
python -m pytest ^
  tests/test_spread_chart_repository.py ^
  tests/test_spread_history_providers.py ^
  tests/test_spread_chart_service.py ^
  tests/test_main_spread_ws_integration.py ^
  tests/test_frontend_spread_scanner.py -v
```

Expected: PASS

- [ ] **Step 2: Run regression-sensitive spread suite**

Run:

```bash
python -m pytest ^
  tests/test_spread_monitor.py ^
  tests/test_spread_history_stats.py ^
  tests/test_spread_providers.py ^
  tests/test_main_ws_broadcast.py ^
  tests/test_main_settings_security.py -v
```

Expected: PASS

- [ ] **Step 3: Launch the app locally and perform real browser smoke**

Manual checklist:
- log in
- open `Spread Scanner`
- select a live symbol
- switch `resolution`
- switch `range`
- zoom with mouse wheel
- pan backward into unloaded history and trigger backfill
- verify `Jump to now`
- verify `Live` becomes `Paused` after manual navigation
- verify live updates resume only after jumping back to now

- [ ] **Step 4: Capture any runtime compromises**

Document only real compromises discovered during smoke:
- exchange API limits
- partial-history warnings
- ECharts performance constraints

- [ ] **Step 5: Prepare execution handoff**

Before coding, confirm whether to execute:
1. inline in this session;
2. via subagent-driven task execution.
