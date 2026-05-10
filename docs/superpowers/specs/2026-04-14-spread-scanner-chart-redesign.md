# Spread Scanner Chart Redesign

## Summary

`Spread Scanner` needs to move from a minimal SVG sparkline into a real terminal-style charting surface. The new chart must explain both price divergence and spread behavior over time, support historical backfill, and remain interactive under normal live polling conditions.

The redesign replaces the current single-line chart with a two-pane chart built in the browser using `Apache ECharts`:
- top pane: `Binance` and `Bybit` price history on a shared time axis;
- bottom pane: spread analytics with zero line, standard-deviation bands, executable spread overlays, and a `z-score` histogram.

The backend must stop treating chart history as a side effect of live spread polling only. It must expose a dedicated chart API that can fill missing historical ranges from public exchange history, cache them locally, and return aligned time-series payloads for the selected symbol, resolution, and range.

## Goals

- Replace the current non-informative spread chart with a fully interactive charting experience.
- Render two exchange price series and spread analytics on linked panes with axes and crosshair.
- Support both `resolution` and `range` as separate controls.
- Support mouse-wheel zoom, drag pan, selection zoom, and scrolling back into history.
- Backfill historical data from public exchange APIs on demand for the active symbol.
- Cache historical candles locally to avoid repeated backfill calls for the same time windows.
- Keep live updates anchored to the right edge only while the user remains in `Live` mode.

## Non-Goals

- No server-side Plotly image or HTML rendering.
- No tick-level storage.
- No preloading of historical data for all symbols.
- No spread trade execution work in this redesign.
- No attempt to make the chart reusable for unrelated tabs in this phase.

## Current Problems

The current implementation has structural limitations:
- the chart is a single SVG polyline with no axes, scales, zero line, tooltip, or interaction;
- timeframe selection only swaps the requested spread-candle bucket size and does not provide a meaningful historical browsing model;
- there is no historical backfill, so charts depend on whatever was collected after local server startup;
- `z-score` is rendered as text below the chart instead of as an analytical visual layer;
- exchange price lines are not shown, so the user cannot see why the spread widened or converged.

These problems cannot be solved by visual polish alone. The data contract, storage, and frontend chart layer all need to change.

## Architecture

### Frontend Charting

The chart surface will use `Apache ECharts` directly in the browser.

Why `Apache ECharts`:
- supports linked panes and shared crosshair;
- supports `dataZoom`, mouse-wheel zoom, drag pan, and zoom reset behavior;
- is easier to style for a terminal-like interface than a Python-rendered chart;
- supports overlay lines, histograms, reference bands, legends, and custom tooltip formatting.

The current `spread-chart.js` must become a dedicated chart controller that:
- initializes and destroys one ECharts instance;
- maps backend payloads into ECharts series and axes;
- preserves viewport state;
- tracks `Live` versus historical exploration mode;
- updates only the right edge when live data changes and the chart is still pinned to now.

### Backend Chart Contour

The chart redesign adds a dedicated backend path for historical chart data:
- exchange history fetchers for Binance and Bybit public OHLCV history;
- local candle cache tables for exchange-native historical candles;
- a chart service that loads from cache, backfills gaps, aligns both exchanges by timestamp, computes spread series and rolling analytics, and returns a single frontend-ready payload.

This chart contour should stay adjacent to `SpreadMonitor`, not inside it. `SpreadMonitor` remains responsible for overview/live scanner state. The new chart service becomes responsible for historical chart assembly.

## UX Design

### Toolbar Model

The chart toolbar will expose:
- `Resolution`: `1m`, `5m`, `15m`, `1h`
- `Range`: `1h`, `4h`, `12h`, `1d`, `3d`, `7d`
- toggles:
  - `Prices`
  - `Raw Spread`
  - `Exec Spreads`
  - `Z-score`
  - `Std Bands`
- a `Live` status indicator
- a `Jump to now` button

`Resolution` defines candle aggregation size.

`Range` defines the target visible history window and backfill request size.

### Pane Layout

Top pane:
- `Binance` and `Bybit` price lines
- price axis on the right
- shared time axis with the lower pane
- legend and hover values

Bottom pane:
- `raw spread %` as the primary line
- bold zero line
- `+1σ / -1σ` and `+2σ / -2σ` reference bands
- optional `Exec LB/SB` and `Exec LBy/SBn` overlays
- `z-score` as a histogram visual layer, not just a textual stat

### Navigation Behavior

- mouse wheel zooms along the time axis
- drag pans left and right through history
- brush or drag-select zooms into a narrower window
- `Jump to now` restores the live viewport
- when the user manually pans or zooms away from the right edge, `Live` mode turns off
- while `Live` is off, incoming updates do not snap the viewport back to the present

This interaction model is required; otherwise the chart will remain frustrating in practice even if the visuals improve.

## Data Model

### Existing Data Limitations

Current `spread_candles` are not enough for the redesign because they only preserve derived spread aggregates and last-close fields. They do not provide a robust source of historical per-exchange price series for free navigation across arbitrary ranges.

### New Cached Candle Store

Add exchange-native history tables for chart caching.

Each cached candle record should include:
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
- optional source marker if useful for debugging

Primary key:
- `(exchange, symbol, resolution, bucket_start_ts)`

This cache is lazy:
- only populated for symbols that the user opens in the chart;
- only for the requested range and resolution;
- only for missing intervals.

### Derived Chart Series

The chart service will align Binance and Bybit candles on timestamp and derive:
- `binance_close`
- `bybit_close`
- `raw_spread_pct`
- `exec_lb_sb_pct`
- `exec_lby_sbn_pct`
- rolling mean
- rolling standard deviation
- `z_score`
- `std_band_pos_1`
- `std_band_neg_1`
- `std_band_pos_2`
- `std_band_neg_2`

The frontend should receive these as explicit series. It should not recompute analytics independently.

## Data Loading Strategy

### Request Flow

1. User selects a symbol.
2. User selects `resolution` and `range`.
3. Frontend requests `get_spread_chart`.
4. Backend checks local cached candles for both exchanges over the requested time window.
5. If either side is missing coverage, backend fetches only the missing public history range.
6. Backend writes fetched candles into the local cache.
7. Backend aligns both exchanges, computes derived spread analytics, and returns the assembled chart payload.

### Range and Windowing

The request model should support:
- `canonical_symbol`
- `resolution`
- `range`
- optional `from_ts`
- optional `to_ts`

Normal UI usage will rely on `resolution + range`.

When the user pans far enough left that the client reaches the loaded boundary, frontend can request an older window explicitly using `from_ts/to_ts` without resetting current viewport state.

### Live Edge Updates

Once chart history is loaded:
- live updates may append or revise the rightmost candle from the current `SpreadMonitor` snapshot state;
- this only auto-scrolls if the chart is still in `Live` mode;
- otherwise the new data updates internal series but does not move the viewport.

## API Contract

### New Request

`get_spread_chart`

Input:
- `canonical_symbol`
- `resolution`
- `range`
- optional `from_ts`
- optional `to_ts`

Output:
- chart metadata
- loaded window bounds
- `is_live`
- `series.prices.binance`
- `series.prices.bybit`
- `series.spread.raw`
- `series.spread.exec_lb_sb`
- `series.spread.exec_lby_sbn`
- `series.spread.z_score`
- `series.spread.std_bands`
- summary stats for the loaded window

### Optional Follow-Up

If needed after initial delivery:
- `spread_chart_update`

This would let backend push right-edge updates over WebSocket. It is optional for the first redesign slice if polling the active chart proves simpler.

## Backend Components

### New Units

- `spread_history_provider_base.py`
  - interface for historical candle loading

- `binance_spread_history_provider.py`
  - public historical candle fetches for Binance Futures

- `bybit_spread_history_provider.py`
  - public historical candle fetches for Bybit Futures

- `spread_chart_service.py`
  - cache coverage checks
  - backfill orchestration
  - exchange candle alignment
  - derived series calculation
  - payload assembly

- repository additions or a dedicated `spread_chart_repository.py`
  - candle cache reads and writes
  - coverage checks

### Existing Units to Update

- `backend/storage/database.py`
  - create chart cache tables

- `backend/main.py`
  - wire history providers and chart service on startup
  - expose `get_spread_chart`

- `frontend/js/spread-chart.js`
  - replace SVG renderer with ECharts controller

- `frontend/js/spread-scanner.js`
  - add `resolution` and `range` state
  - request chart payloads
  - manage `Live`/`Paused` mode and `Jump to now`

- `frontend/index.html`
  - replace old timeframe control with separate `resolution` and `range`
  - add chart toggles and live controls

- `frontend/css/style.css`
  - style the richer chart toolbar and stats layout

## Error Handling

- If one exchange history API fails, the response must remain explicit and non-silent.
  - either return partial coverage with a clear warning field;
  - or fail the chart request with a user-visible error.
- Missing historical coverage should not crash the tab.
- Empty windows should render a proper no-data chart state, not a broken container.
- Cache writes must be idempotent.
- Backfill requests should be bounded by sane maximum range limits to avoid accidental overload.

## Testing Strategy

### Backend Unit Tests

- history provider response parsing
- cache coverage calculation
- gap backfill planning
- candle alignment across exchanges
- derived spread and rolling-std calculations
- `z-score` series generation

### Backend Integration Tests

- `get_spread_chart` with fully cached data
- `get_spread_chart` with partial-cache backfill
- chart payload shape under missing-data conditions
- startup wiring in `main.py`

### Frontend Tests

- toolbar state for `resolution`, `range`, toggles, and `Jump to now`
- `Live` to `Paused` state transition on manual navigation
- chart request lifecycle
- empty/error chart states
- details cards staying consistent with selected symbol and loaded chart window

### Runtime Verification

Manual smoke must cover:
- real symbol selection
- range switch
- resolution switch
- mouse-wheel zoom
- pan into older history with backfill
- `Jump to now`
- live updates while pinned to the right edge
- stable behavior when paused in historical view

## Implementation Order

1. Replace the chart spec and UI contract.
2. Add backend cache tables and repository methods for exchange-native historical candles.
3. Add Binance and Bybit historical candle providers.
4. Add chart service with cache coverage, backfill, alignment, and derived series.
5. Expose `get_spread_chart` in the WebSocket gateway.
6. Replace the frontend SVG renderer with an ECharts-based controller.
7. Add toolbar controls, state model, and `Live`/`Jump to now` behavior.
8. Rework details layout so the graph owns `z-score` visualization and the cards remain concise.
9. Add tests and run runtime smoke with the real server.

## Accepted Decisions

- `Apache ECharts` in the browser, not Python Plotly rendering
- separate `resolution` and `range`
- on-demand historical backfill from public exchange APIs
- scrollable and zoomable historical navigation
- `Live` mode that disables itself on manual history navigation
- top price pane plus lower spread-analysis pane
