# Spread Scanner Design

## Summary

`Spread Scanner` is a new embedded module inside `Funding Sniper` for monitoring persistent inter-exchange spreads between Binance Futures and Bybit Futures. The first release adds live spread discovery, aggregated historical spread candles, spread analytics, and a dedicated UI tab, while explicitly excluding spread trade execution.

The module must behave as an isolated contour inside the current application:
- separate backend service lifecycle;
- separate spread domain/storage/contracts;
- minimal integration points with existing exchange adapters, database startup, WebSocket gateway, and UI shell.

The implementation must preserve current funding/trading behavior and remain extensible for future spread execution and additional exchanges.

## Goals

- Detect persistent spreads across all common `USDT perpetual` symbols on Binance and Bybit.
- Show only opportunities that remain above the configured threshold for at least 60 seconds.
- Maintain aggregated spread history for charts and convergence analysis.
- Add a dedicated `Spread Scanner` tab with overview list, chart, and details panel.
- Prepare domain models and interfaces for a future phase 2 spread-execution contour.

## Non-Goals

- No automatic trade execution.
- No Telegram alerts.
- No liquidity-based ranking.
- No user-specific thresholds in v1.
- No full tick persistence.

## Architecture

### Runtime Contour

The new contour will consist of:
- `SpreadMonitor` for orchestration and periodic recomputation;
- exchange-specific spread providers for latest market snapshots;
- symbol registry and matcher for canonical symbol normalization;
- event tracker for threshold persistence rules;
- candle aggregator for spread history buckets;
- repository layer for spread tables and settings;
- WebSocket serialization for overview/history/details;
- dedicated frontend modules for the new tab.

### Integration Boundaries

Existing modules stay responsible for current features:
- `FundingMonitor` remains the funding-only polling service.
- `TaskManager` and executors remain trade-only.
- existing exchange adapters remain the source of reusable exchange metadata and funding values where possible.

New spread code must not be mixed into current funding/trading business logic except through explicit reuse points.

## Data Flow

1. On startup, `SpreadMonitor` loads the common symbol universe through the registry/matcher.
2. Binance and Bybit spread providers connect to public market streams and maintain latest top-of-book and last-price state per symbol.
3. On a monitor cadence of roughly 2-5 seconds, `SpreadMonitor` builds canonical spread snapshots.
4. Metrics helpers compute:
   - raw spread by midpoint-symmetric formula;
   - executable spread for `Long Binance / Short Bybit`;
   - executable spread for `Long Bybit / Short Binance`.
5. `SpreadEventTracker` updates active signal state against the global threshold:
   - start when spread first exceeds threshold;
   - qualify after 60 seconds above threshold;
   - remain active until spread falls below threshold.
6. `SpreadAggregator` updates candle buckets for supported timeframes and persists them in SQLite.
7. WebSocket handlers serve:
   - spread overview;
   - spread history;
   - spread settings;
   - spread symbol details.
8. Frontend renders the overview list, selected chart, and analytics card using backend responses and overview broadcasts.

## Domain Model

### Core Types

The spread contour will introduce focused domain models for:
- canonical symbol mapping;
- per-exchange latest market snapshot;
- combined spread snapshot;
- spread event state;
- spread candle bucket;
- spread history statistics;
- phase 2 execution stub profile.

### Formula Decisions

Raw spread percent will use one symmetric midpoint formula throughout backend, storage, and UI:

`raw_spread_pct = ((bybit_last - binance_last) / midpoint(binance_last, bybit_last)) * 100`

Executable spread directions:
- `Long Binance / Short Bybit`: sell price `bybit_bid`, buy price `binance_ask`
- `Long Bybit / Short Binance`: sell price `binance_bid`, buy price `bybit_ask`

These formulas must be codified in tests and documented inline where used.

## Storage Design

Spread persistence will reuse the existing SQLite connection and additive migration style already present in the project.

### Tables

- `spread_symbol_map`
  - canonical symbol mapping across exchanges
  - active flag
  - future exchange symbol columns kept nullable for expansion

- `spread_candles`
  - aggregated OHLC values for exchange prices and spread metrics
  - close values for bid/ask/funding
  - unique key: `(canonical_symbol, timeframe, bucket_start_ts)`

- `spread_events`
  - active and historical persistent threshold events
  - lifecycle timestamps: started, qualified, last seen, ended
  - convergence fields for threshold and near-zero analytics

- `settings`
  - reused for global threshold and basic spread settings in v1

### History Strategy

Only aggregated history is stored. No full tick persistence is added. The monitor updates candle buckets from live snapshots and the chart reads from storage rather than from the live overview stream.

## Backend Design

### Services and Responsibilities

- `SpreadSymbolRegistry`
  - stores canonical mapping records
  - exposes active universe records

- `SpreadSymbolMatcher`
  - applies deterministic symbol normalization
  - builds the common Binance/Bybit USDT perpetual universe

- `SpreadMarketProviderBase`
  - defines the contract for loading symbol metadata, connecting market streams, and returning latest market snapshots

- `BinanceSpreadProvider` / `BybitSpreadProvider`
  - maintain latest `last`, `bid`, `ask`, and funding references for tracked symbols
  - own reconnect behavior and provider-local logging

- `SpreadEventTracker`
  - manages threshold timers and active event transitions
  - returns qualified opportunities for overview rendering

- `SpreadAggregator`
  - groups snapshots into timeframe buckets
  - produces candle upserts for storage

- `SpreadRepository`
  - isolates SQL for spread tables and settings

- `SpreadMonitor`
  - orchestrates providers, matcher, event tracker, aggregator, and UI broadcasts
  - exposes read APIs for overview/history/details

### Threshold Handling

V1 uses a single global threshold stored in backend settings. This matches the current project architecture and avoids introducing per-user spread state into the existing auth/UI/settings model.

## WebSocket Contracts

The WebSocket gateway will gain new commands:
- `get_spread_overview`
- `get_spread_history`
- `set_spread_threshold`
- `get_spread_settings`
- `get_spread_symbol_details`

The gateway will gain new outbound message types:
- `spread_overview_update`
- `spread_event_update`
- `spread_settings_update`

The overview payload is the lightweight live summary for list rendering. History/details responses remain request/response oriented and read from storage/computed stats.

## Frontend Design

### UI Layout

Add a new `Spread Scanner` tab with three areas:
- left column: persistent spread opportunities list;
- right top: selected symbol chart;
- right bottom: details and analytics card.

### Frontend Modules

- `spread-scanner.js`
  - overview list rendering
  - threshold interactions
  - selection state
  - details fetch/update
  - timeframe/sort controls

- `spread-chart.js`
  - chart lifecycle and redraws
  - mode abstraction for `Spread` and future `Price Overlay`

Initial delivery may ship chart mode `Spread` only, but the module boundary must preserve a later `Price Overlay` addition without contract changes.

## Error Handling

- provider reconnect failures must be logged and retried without crashing the backend;
- missing history for a selected symbol/timeframe must return empty-but-valid responses;
- invalid or partially missing market data for one provider must skip that symbol snapshot for that cycle instead of poisoning the monitor;
- threshold changes must recompute the overview safely without restarting the monitor.

## Testing Strategy

### Unit

- symbol normalization and matching
- raw spread and executable spread formulas
- threshold qualification logic
- sustained duration logic
- candle aggregation
- convergence calculations

### Integration

- spread repository read/write flow
- spread monitor lifecycle
- WebSocket overview/history/details responses
- startup integration with `main.py`

### Frontend

- overview list render
- symbol selection
- timeframe switch
- details card rendering
- chart request flow

## Implementation Order

1. Domain/storage foundation
2. Providers, monitor, event tracker, aggregator
3. WebSocket and lifecycle integration
4. UI tab and chart/details rendering
5. Tests and hardening
6. Phase 2 execution stubs

## Accepted Defaults

- global threshold in v1
- chart built from aggregated history only
- no Telegram integration in v1
- no user-specific spread settings in v1
- no spread execution in v1
