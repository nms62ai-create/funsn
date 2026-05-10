# Project Reference

Last updated: 2026-04-20

## 1. Purpose

This repository is a single-process crypto trading and analytics workstation built as a modular monolith.

At runtime it combines:

- one `aiohttp` backend process
- one SQLite database
- one browser frontend implemented in vanilla HTML/CSS/JS
- one shared WebSocket gateway at `/ws`
- multiple trading and analytics contours sharing the same infrastructure

Historically the project started as a funding-rate trading tool and then grew into a larger terminal with multiple domains:

1. Auth and application shell
2. Funding monitoring
3. Timed funding execution
4. Liquidity Catch (`LC`)
5. Spread scanner analytics
6. Manual spread execution

This is not a microservice architecture. All major services live inside one Python process and are composed in [`backend/main.py`](C:/codex/funding-sniper-gemini-v5/backend/main.py).

## 2. High-Level Architecture

### 2.1 Runtime shape

The runtime can be understood as six layers:

1. Composition root
   - [`backend/main.py`](C:/codex/funding-sniper-gemini-v5/backend/main.py)
   - Builds the app, initializes storage, adapters, domain services, startup hooks, shutdown hooks, HTTP routes, and the WebSocket message router.

2. Transport
   - [`backend/ws/router.py`](C:/codex/funding-sniper-gemini-v5/backend/ws/router.py)
   - [`backend/ws/handlers`](C:/codex/funding-sniper-gemini-v5/backend/ws/handlers)
   - [`backend/ws/contracts`](C:/codex/funding-sniper-gemini-v5/backend/ws/contracts)
   - Frontend transport client in [`frontend/js/ws.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/ws.js)

3. Domain logic
   - [`backend/core`](C:/codex/funding-sniper-gemini-v5/backend/core)
   - Funding monitor, liquidity-catch analysis, spread monitor, spread live bridge, spread chart service, spread execution, and exchange-specific market adapters/providers.

4. Execution workflows
   - [`backend/executor`](C:/codex/funding-sniper-gemini-v5/backend/executor)
   - Timed funding task execution and liquidity-catch trade lifecycle.

5. Persistence
   - [`backend/storage`](C:/codex/funding-sniper-gemini-v5/backend/storage)
   - SQLite schema, encrypted API key storage, repositories, and domain models.

6. Frontend shell
   - [`frontend/index.html`](C:/codex/funding-sniper-gemini-v5/frontend/index.html)
   - [`frontend/js`](C:/codex/funding-sniper-gemini-v5/frontend/js)
   - [`frontend/css/style.css`](C:/codex/funding-sniper-gemini-v5/frontend/css/style.css)

### 2.2 Domain boundaries

The business logic is split into four practical contours:

1. Funding
   - Periodic funding-rate polling from exchanges
   - Negative-rate filtering
   - Funding-rate alerts

2. Timed execution
   - User-created tasks for entering/exiting around funding time `T0`
   - Low-latency order placement
   - Post-trade reconciliation and persistence

3. Liquidity Catch (`LC`)
   - Binance-only strategy
   - Historical event analysis
   - Heatmap and ladder placement
   - Blackout, reconciliation, management phases

4. Spread
   - Cross-exchange symbol matching
   - Full-universe spread discovery
   - Historical spread charting
   - Selected-symbol live WebSocket bridge
   - Manual paired spread execution

Important architectural rule:

- These contours share the same transport, storage, and exchange infrastructure.
- They should not be merged conceptually.
- Funding execution, LC, spread analytics, and spread execution are separate behaviors sharing one host process.

## 3. Repository Layout

### 3.1 Root

- [`run.py`](C:/codex/funding-sniper-gemini-v5/run.py)
  Thin launcher that imports the backend app and starts `aiohttp`.

- [`AI_AGENT_PROJECT_DESCRIPTION.md`](C:/codex/funding-sniper-gemini-v5/AI_AGENT_PROJECT_DESCRIPTION.md)
  Short agent-oriented onboarding summary.

- [`README.md`](C:/codex/funding-sniper-gemini-v5/README.md)
  Human quick-start and high-level summary.

- [`docs`](C:/codex/funding-sniper-gemini-v5/docs)
  Internal docs, specs, plans, and now this reference file.

- [`data`](C:/codex/funding-sniper-gemini-v5/data)
  Mutable runtime state such as the SQLite database, master key, and logs.

- [`.env.example`](C:/codex/funding-sniper-gemini-v5/.env.example)
  Environment template.

### 3.2 Backend directories

- [`backend/auth`](C:/codex/funding-sniper-gemini-v5/backend/auth)
  Authentication manager and middleware.

- [`backend/core`](C:/codex/funding-sniper-gemini-v5/backend/core)
  Domain services and exchange abstractions.

- [`backend/core/exchanges`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges)
  Exchange adapters plus spread market/history providers.

- [`backend/executor`](C:/codex/funding-sniper-gemini-v5/backend/executor)
  Execution workflows for timed funding tasks and liquidity catch.

- [`backend/storage`](C:/codex/funding-sniper-gemini-v5/backend/storage)
  Data models, schema, crypto helpers, repositories.

- [`backend/notifier`](C:/codex/funding-sniper-gemini-v5/backend/notifier)
  Telegram notifier.

- [`backend/ws`](C:/codex/funding-sniper-gemini-v5/backend/ws)
  WebSocket router, handlers, and payload builders.

### 3.3 Frontend directories

- [`frontend/index.html`](C:/codex/funding-sniper-gemini-v5/frontend/index.html)
  Main authenticated application shell.

- [`frontend/login.html`](C:/codex/funding-sniper-gemini-v5/frontend/login.html)
  Login page.

- [`frontend/js`](C:/codex/funding-sniper-gemini-v5/frontend/js)
  App bootstrap, tab controllers, transport, API helpers.

- [`frontend/js/api`](C:/codex/funding-sniper-gemini-v5/frontend/js/api)
  Thin per-domain request wrappers around the shared WebSocket client.

- [`frontend/js/spread`](C:/codex/funding-sniper-gemini-v5/frontend/js/spread)
  Spread-specific helper modules.

- [`frontend/vendor`](C:/codex/funding-sniper-gemini-v5/frontend/vendor)
  Bundled third-party frontend assets, currently `echarts`.

### 3.4 Tests

All tests live in [`tests`](C:/codex/funding-sniper-gemini-v5/tests).

The suite is not purely unit-test based. It mixes:

- unit tests
- repository tests
- exchange adapter tests
- transport/WS contract tests
- startup/integration tests
- source-contract tests for frontend structure and behavior

## 4. Startup and Shutdown Lifecycle

Startup and shutdown are orchestrated in [`backend/main.py`](C:/codex/funding-sniper-gemini-v5/backend/main.py).

### 4.1 Startup sequence

At startup the app performs these major steps:

1. Configure logging
   - Console and rotating file logging
   - Exchange-aware timestamps via `ExchangeAwareFormatter`

2. Initialize storage
   - [`KeyVault`](C:/codex/funding-sniper-gemini-v5/backend/storage/crypto.py) for encrypted secrets
   - [`Database`](C:/codex/funding-sniper-gemini-v5/backend/storage/database.py) for SQLite schema and migrations

3. Initialize auth
   - [`AuthManager`](C:/codex/funding-sniper-gemini-v5/backend/auth/manager.py)
   - Default admin bootstrap if the database is empty

4. Create exchange adapters
   - Binance and Bybit full trading adapters
   - Additional spread-only providers for supported exchanges

5. Load saved API keys from the database
   - Keys are decrypted via `KeyVault`
   - Adapters are configured with credentials if keys exist

6. Connect exchanges
   - Adapters prepare REST/WS sessions
   - Runtime status is made available to the frontend

7. Build domain services
   - Funding monitor
   - Funding observation service
   - Spread matcher, aggregator, tracker, monitor, warm pool, chart service, live bridge, repository, execution service
   - Task manager
   - Telegram notifier

8. Wire callbacks and WS broadcasting
   - Funding updates
   - Task status updates
   - Trade logs
   - Spread live updates
   - Spread execution updates

9. Start background loops
   - Funding monitor poll loop
   - Spread monitor poll loop
   - Spread execution refresh loop

### 4.2 Shutdown sequence

On shutdown the app:

- cancels background tasks
- stops spread and funding services
- disconnects exchange adapters
- closes the SQLite connection
- closes active WebSocket clients

## 5. HTTP and WebSocket Surface

### 5.1 HTTP routes

Defined in [`backend/main.py`](C:/codex/funding-sniper-gemini-v5/backend/main.py):

- `POST /api/login`
- `POST /api/register`
- `GET /ws`
- `GET /`
- `GET /index.html`
- `GET /login.html`
- static frontend assets under `/css/`, `/js/`, `/vendor/`

HTTP is minimal. Nearly all authenticated application behavior goes through the WebSocket.

### 5.2 WebSocket transport model

Transport is shared between backend and frontend:

- Frontend client: [`frontend/js/ws.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/ws.js)
- Backend router: [`backend/ws/router.py`](C:/codex/funding-sniper-gemini-v5/backend/ws/router.py)

Pattern:

1. Frontend sends `{type, data, request_id}`
2. Backend routes by `type`
3. Handler replies with `{type, data, request_id}`
4. Frontend resolves the matching pending request promise

The backend also sends unsolicited broadcast events for live UI updates.

### 5.3 Registered WebSocket commands

The command map is assembled in [`backend/main.py`](C:/codex/funding-sniper-gemini-v5/backend/main.py).

Funding commands:

- `get_funding`
- `set_threshold`
- `refresh_funding`

Trading commands:

- `create_task`
- `start_task`
- `stop_task`
- `emergency_stop`
- `get_active_tasks`

History commands:

- `get_history`
- `get_logs`

Settings/authenticated shell commands:

- `save_api_keys`
- `get_exchanges_status`
- `delete_api_keys`
- `save_telegram`
- `test_telegram`
- `get_settings`
- `change_password`
- `get_connection_status`

Spread analytics commands:

- `get_spread_overview`
- `start_spread_scanner`
- `stop_spread_scanner`
- `connect_spread_ws`
- `disconnect_spread_ws`
- `get_spread_history`
- `get_spread_chart`
- `get_spread_symbol_details`
- `get_spread_settings`
- `set_spread_threshold`

Spread execution commands:

- `open_spread_position`
- `close_spread_position`
- `recover_spread_position`
- `get_active_spread_positions`
- `get_spread_position_history`

### 5.4 Main broadcast/event types

Common event families observed in code and tests:

- `init`
- `funding_update`
- `trade_status`
- `log_entry`
- `spread_overview_update`
- `spread_live_update`
- `spread_ws_connected`
- `spread_ws_disconnected`
- `spread_chart_response`
- `spread_symbol_details`
- `spread_position_opened`
- `spread_position_update`
- `spread_position_closed`
- `spread_position_recovered`
- `active_spread_positions`
- `spread_position_history`

## 6. Configuration and Environment

Runtime configuration is centralized in [`backend/config.py`](C:/codex/funding-sniper-gemini-v5/backend/config.py).

Major groups:

- Server
  - `HOST`
  - `PORT`

- Security
  - `JWT_SECRET`
  - admin bootstrap values

- Trading defaults
  - funding threshold
  - order timeout
  - funding poll interval
  - aggressive entry mode

- Spread defaults
  - spread threshold
  - spread monitor cadence
  - UI refresh cadence
  - convergence settings
  - live throttle
  - warm-pool size
  - spread execution refresh cadence

- T0 timing quality thresholds
  - clock sample count
  - RTT limits
  - uncertainty limits
  - early entry margin

- Telegram settings

Paths such as the database file and master key are derived from the repository `data` directory.

## 7. Backend Module Map

### 7.1 Composition and dependency container

- [`backend/main.py`](C:/codex/funding-sniper-gemini-v5/backend/main.py)
  - main composition root
  - logging
  - startup/shutdown
  - WS and HTTP routes
  - global runtime service instances

- [`backend/app_context.py`](C:/codex/funding-sniper-gemini-v5/backend/app_context.py)
  - lightweight dependency container passed into WS handlers

### 7.2 Auth

- [`backend/auth/manager.py`](C:/codex/funding-sniper-gemini-v5/backend/auth/manager.py)
  - user creation
  - login
  - JWT issuance
  - password change

- [`backend/auth/middleware.py`](C:/codex/funding-sniper-gemini-v5/backend/auth/middleware.py)
  - HTTP auth middleware
  - WebSocket token verification

### 7.3 Core services

#### Funding

- [`backend/core/funding_monitor.py`](C:/codex/funding-sniper-gemini-v5/backend/core/funding_monitor.py)
  - polls connected exchanges for funding rates
  - filters by negative threshold
  - caches results
  - notifies subscribers

- [`backend/core/lc_observer.py`](C:/codex/funding-sniper-gemini-v5/backend/core/lc_observer.py)
  - `FundingEventObserver`
    - builds post-funding observations from public trade tape
  - `FundingObservationService`
    - background observer scheduling capture windows around `T0`
    - persists historical funding-event behavior for later LC analysis

#### Spread analytics

- [`backend/core/spread_symbol_matcher.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_symbol_matcher.py)
  - matches exchange symbols into a canonical cross-exchange universe

- [`backend/core/spread_symbol_registry.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_symbol_registry.py)
  - record definitions and helpers for canonical spread symbols

- [`backend/core/spread_aggregator.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_aggregator.py)
  - accumulates snapshots into spread candles

- [`backend/core/spread_event_tracker.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_event_tracker.py)
  - tracks qualification state for spread events
  - active/inactive event lifecycle

- [`backend/core/spread_metrics.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_metrics.py)
  - raw and executable spread calculations

- [`backend/core/spread_monitor.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_monitor.py)
  - full-universe scanner
  - fetches Binance and Bybit market snapshots
  - computes raw and executable spreads
  - updates tracker state
  - persists spread candles and events
  - keeps latest in-memory snapshots

- [`backend/core/spread_chart_service.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_chart_service.py)
  - historical chart builder
  - fills data windows from cache/providers
  - synchronizes exchange candles by bucket
  - computes spread series, z-score, and standard-deviation bands

- [`backend/core/spread_live_bridge.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_live_bridge.py)
  - selected-symbol live WebSocket bridge
  - top-of-book and trade-tape state for the currently selected spread symbol
  - freshness/staleness handling
  - reconnect logic
  - publishes live spread payloads

- [`backend/core/spread_warm_pool.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_warm_pool.py)
  - tracks a shortlist of hot symbols
  - keeps seed snapshots for handoff into live selected-symbol mode

#### Spread execution

- [`backend/core/spread_execution.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_execution.py)
  - manual paired spread execution service
  - validates payloads
  - normalizes order size and price
  - opens a two-leg spread position
  - tracks opening and closing lifecycle
  - computes live and realized PnL
  - persists active positions and history
  - supports recovery for close failures

#### Liquidity Catch support

- [`backend/core/lc_analyzer.py`](C:/codex/funding-sniper-gemini-v5/backend/core/lc_analyzer.py)
  - historical funding-event analysis for LC decisioning

- [`backend/core/lc_heatmap.py`](C:/codex/funding-sniper-gemini-v5/backend/core/lc_heatmap.py)
  - local orderbook model and heatmap/zone helpers

### 7.4 Exchange adapters and providers

Main trading adapters:

- [`backend/core/exchanges/binance.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/binance.py)
  - market data
  - trading
  - time sync
  - REST and WS order flows
  - symbol exposure and reconciliation helpers

- [`backend/core/exchanges/bybit.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/bybit.py)
  - public/private market data
  - trading via WS and REST
  - leverage/margin mode management
  - order status and symbol exposure helpers

Spread-only providers:

- [`backend/core/exchanges/binance_spread_provider.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/binance_spread_provider.py)
- [`backend/core/exchanges/bybit_spread_provider.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/bybit_spread_provider.py)
- [`backend/core/exchanges/okx_spread_provider.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/okx_spread_provider.py)
- [`backend/core/exchanges/mexc_spread_provider.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/mexc_spread_provider.py)
- [`backend/core/exchanges/bitget_spread_provider.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/bitget_spread_provider.py)
- [`backend/core/exchanges/bingx_spread_provider.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/bingx_spread_provider.py)

Historical spread providers:

- [`backend/core/exchanges/binance_spread_history_provider.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/binance_spread_history_provider.py)
- [`backend/core/exchanges/bybit_spread_history_provider.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/bybit_spread_history_provider.py)

Base contracts:

- [`backend/core/exchange_base.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchange_base.py)
- [`backend/core/exchanges/spread_market_provider_base.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/spread_market_provider_base.py)
- [`backend/core/exchanges/spread_history_provider_base.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/spread_history_provider_base.py)

## 8. Execution Layer

### 8.1 Task manager

- [`backend/executor/task_manager.py`](C:/codex/funding-sniper-gemini-v5/backend/executor/task_manager.py)

Responsibilities:

- creates and validates trading tasks
- stores active tasks in memory
- starts and stops tasks
- routes tasks to either `TradeExecutor` or `LiquidityCatchExecutor`
- persists completed trade records
- performs post-trade income reconciliation
- publishes logs and task-status updates to the UI

### 8.2 Timed funding executor

- [`backend/executor/trade_executor.py`](C:/codex/funding-sniper-gemini-v5/backend/executor/trade_executor.py)

Responsibilities:

- orderbook and public-trade warmup
- exchange clock sync and T0 timing safety gates
- entry order placement
- fill tracking
- close order placement
- optimistic fill handling where supported
- low-latency logging and state transitions
- final `TradeRecord` assembly

This is one of the most timing-sensitive files in the repo.

### 8.3 Liquidity Catch executor

- [`backend/executor/lc_executor.py`](C:/codex/funding-sniper-gemini-v5/backend/executor/lc_executor.py)

Responsibilities:

- phase-based lifecycle for `LC`
- historical analysis
- warmup and readiness checks
- qualification decision
- ladder placement
- blackout phase
- reconciliation
- management
- cleanup

Supporting LC state definitions live in:

- [`backend/executor/lc_state.py`](C:/codex/funding-sniper-gemini-v5/backend/executor/lc_state.py)

Order pricing helpers live in:

- [`backend/executor/order_strategies.py`](C:/codex/funding-sniper-gemini-v5/backend/executor/order_strategies.py)

## 9. Persistence and Data Model

### 9.1 Database

The SQLite schema is declared in [`backend/storage/database.py`](C:/codex/funding-sniper-gemini-v5/backend/storage/database.py).

Major tables:

- `users`
- `api_keys`
- `trades`
- `logs`
- `settings`
- `funding_event_observations`
- `spread_symbol_map`
- `spread_candles`
- `spread_events`
- `spread_trade_profiles`
- `spread_exchange_candles`
- `spread_positions`
- `spread_position_legs`

### 9.2 Secret storage

- [`backend/storage/crypto.py`](C:/codex/funding-sniper-gemini-v5/backend/storage/crypto.py)
  - encrypts API keys at rest via the master key

### 9.3 Core models

- [`backend/storage/models.py`](C:/codex/funding-sniper-gemini-v5/backend/storage/models.py)
  - funding rates
  - orderbook snapshots
  - order results
  - trade tasks
  - trade records
  - logs
  - funding-event observations

- [`backend/storage/spread_models.py`](C:/codex/funding-sniper-gemini-v5/backend/storage/spread_models.py)
  - spread snapshots
  - spread signal states
  - trade profiles
  - candles
  - exchange candles
  - spread positions
  - spread legs

### 9.4 Spread repository

- [`backend/storage/spread_repository.py`](C:/codex/funding-sniper-gemini-v5/backend/storage/spread_repository.py)

Responsibilities:

- symbol-map persistence
- spread candles and exchange candle persistence
- spread event persistence
- spread settings storage
- active spread position persistence
- spread history queries

## 10. Frontend Module Map

### 10.1 App shell

- [`frontend/js/app.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/app.js)
  - bootstrap
  - auth token guard
  - tab routing
  - initialization order
  - UTC clock

- [`frontend/js/ws.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/ws.js)
  - shared WebSocket connection
  - reconnect logic
  - request/response correlation
  - event fan-out to modules

### 10.2 Feature controllers

- [`frontend/js/funding.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/funding.js)
  - funding table
  - sorting
  - threshold controls
  - refresh

- [`frontend/js/trading.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/trading.js)
  - funding task creation UI
  - active task rendering
  - log window
  - Liquidity Catch panel handling

- [`frontend/js/history.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/history.js)
  - trade history grid
  - summary stat cards

- [`frontend/js/settings.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/settings.js)
  - API key management
  - Telegram settings
  - password change
  - exchange status indicators

### 10.3 Spread frontend

Primary shell:

- [`frontend/js/spread-scanner.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/spread-scanner.js)

Responsibilities:

- spread tab orchestration
- overview loading
- selection management
- live WS integration
- chart loading
- symbol detail loading
- trade dock state
- active spread position card
- spread execution history block

Spread helper modules:

- [`frontend/js/spread/spread-state.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/spread/spread-state.js)
- [`frontend/js/spread/spread-data.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/spread/spread-data.js)
- [`frontend/js/spread/spread-view.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/spread/spread-view.js)
- [`frontend/js/spread/spread-chart-controller.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/spread/spread-chart-controller.js)

Chart wrapper:

- [`frontend/js/spread-chart.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/spread-chart.js)

API wrapper:

- [`frontend/js/api/spread-api.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/api/spread-api.js)

### 10.4 API helper files

Thin per-domain request wrappers:

- [`frontend/js/api/funding-api.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/api/funding-api.js)
- [`frontend/js/api/history-api.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/api/history-api.js)
- [`frontend/js/api/settings-api.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/api/settings-api.js)
- [`frontend/js/api/spread-api.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/api/spread-api.js)
- [`frontend/js/api/trading-api.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/api/trading-api.js)

## 11. Main Runtime Flows

### 11.1 Login flow

1. User opens `login.html`
2. Credentials are sent to `/api/login`
3. Backend validates via `AuthManager`
4. JWT is stored in local storage
5. Frontend connects to `/ws`
6. Initial `auth` message authenticates the WebSocket

### 11.2 Funding monitor flow

1. `FundingMonitor` polls exchanges concurrently
2. Negative funding rates are filtered by threshold
3. Rates are cached in memory
4. Subscribers are notified
5. Main app broadcasts `funding_update`
6. Frontend funding tab renders the table

### 11.3 Funding task execution flow

1. User creates a task in the Trading tab
2. WS `create_task` reaches `TaskManager`
3. `TaskManager` validates payload and stores a `TradeTask`
4. `start_task` starts either `TradeExecutor` or `LiquidityCatchExecutor`
5. Executor warms up market data and trading channels
6. Entry and exit orders are placed
7. Executor emits logs and status updates
8. `TaskManager` reconciles income history if available
9. `TradeRecord` is written to the database
10. History tab later reads the persisted result

### 11.4 Liquidity Catch flow

1. User creates a task with strategy `L`
2. `TaskManager` routes execution to `LiquidityCatchExecutor`
3. Historical funding-event analysis is loaded
4. Orderbook/trade warmup and qualification happen before placement
5. Ladder orders are placed
6. Blackout and management phases run
7. Reconciliation and cleanup finalize the trade

### 11.5 Spread scanner analytics flow

1. `SpreadMonitor` loads Binance and Bybit symbol universes
2. `SpreadSymbolMatcher` builds a canonical common universe
3. Scanner periodically fetches market snapshots from both exchanges
4. Raw and executable spread metrics are computed
5. `SpreadAggregator` rolls snapshots into spread candles
6. `SpreadEventTracker` updates event qualification state
7. Repository persists symbol map, candles, and events
8. Frontend requests overview, details, and chart payloads over WS

### 11.6 Selected-symbol spread live flow

1. User selects a spread symbol in the spread tab
2. Frontend sends `connect_spread_ws`
3. `SpreadLiveBridge` subscribes to orderbook and optional trade streams for both exchanges
4. Live payload is built from best bid/ask and recent trade tape
5. Bridge publishes `spread_live_update`
6. Frontend updates the selected-symbol live panel and chart tail

### 11.7 Manual spread execution flow

1. User chooses `BUY_SPREAD` or `SELL_SPREAD` in the spread trade dock
2. Frontend builds a normalized market-entry payload
3. WS `open_spread_position` reaches `SpreadExecutionService`
4. Service validates exchanges, symbols, leverage, reference prices, and quantities
5. Two legs are submitted as one paired spread position
6. Active spread position is stored in SQLite and held in memory through repository reads
7. Background refresh reconciles `OPENING`, `CLOSING`, and failure states
8. Frontend shows live PnL, fees, legs, close/recover actions, and history

## 12. Spread Contour Deep Dive

The spread contour is not one file. It is a set of cooperating sub-systems.

### 12.1 Discovery and analytics

- `SpreadMonitor`
- `SpreadAggregator`
- `SpreadEventTracker`
- `SpreadRepository`
- market snapshot providers

This side owns:

- full-universe discovery
- qualification logic
- candle creation
- event persistence
- overview generation

### 12.2 Selected-symbol live bridge

- `SpreadLiveBridge`

This side owns:

- one currently selected symbol
- orderbook freshness
- optional public trade streams
- reconnect/staleness
- live tradeable spread state

### 12.3 Historical charting

- `SpreadChartService`

This side owns:

- historical window resolution
- cache coverage checks
- remote history fetch fallback
- bucket alignment
- z-score and standard-deviation analytics

### 12.4 Warm handoff

- `SpreadWarmPool`

This side owns:

- shortlist ranking
- selected-symbol pinning
- seed snapshot handoff

### 12.5 Manual spread execution

- `SpreadExecutionService`
- spread position models
- spread repository active/history queries
- spread execution WS handlers/contracts

This side owns:

- two-leg entry and close
- active-position lifecycle
- real-time PnL snapshot
- close failure recovery
- spread trade history

### 12.6 Why the split matters

The spread tab in the UI visually looks like one feature, but the backend is already split into:

- scanner analytics
- selected-symbol live bridge
- chart analytics
- execution

Future work should preserve these boundaries.

## 13. Test Suite Map

### 13.1 Auth and security

- [`tests/test_auth_manager.py`](C:/codex/funding-sniper-gemini-v5/tests/test_auth_manager.py)
- [`tests/test_auth_middleware.py`](C:/codex/funding-sniper-gemini-v5/tests/test_auth_middleware.py)
- [`tests/test_main_settings_security.py`](C:/codex/funding-sniper-gemini-v5/tests/test_main_settings_security.py)
- [`tests/test_crypto.py`](C:/codex/funding-sniper-gemini-v5/tests/test_crypto.py)

### 13.2 Exchange adapters

- [`tests/test_binance_public_ws.py`](C:/codex/funding-sniper-gemini-v5/tests/test_binance_public_ws.py)
- [`tests/test_binance_ws_signature.py`](C:/codex/funding-sniper-gemini-v5/tests/test_binance_ws_signature.py)
- [`tests/test_bybit_market_data.py`](C:/codex/funding-sniper-gemini-v5/tests/test_bybit_market_data.py)
- [`tests/test_bybit_private_ws.py`](C:/codex/funding-sniper-gemini-v5/tests/test_bybit_private_ws.py)
- [`tests/test_bybit_trading_api.py`](C:/codex/funding-sniper-gemini-v5/tests/test_bybit_trading_api.py)
- [`tests/test_bybit_emergency_flatten.py`](C:/codex/funding-sniper-gemini-v5/tests/test_bybit_emergency_flatten.py)

### 13.3 Funding and timed execution

- [`tests/test_task_manager.py`](C:/codex/funding-sniper-gemini-v5/tests/test_task_manager.py)
- [`tests/test_trade_executor_latency.py`](C:/codex/funding-sniper-gemini-v5/tests/test_trade_executor_latency.py)
- [`tests/test_trade_executor_post_t0_safety.py`](C:/codex/funding-sniper-gemini-v5/tests/test_trade_executor_post_t0_safety.py)
- [`tests/test_trade_executor_buy_timeout_recovery.py`](C:/codex/funding-sniper-gemini-v5/tests/test_trade_executor_buy_timeout_recovery.py)
- [`tests/test_trade_executor_sell_timeout_recovery.py`](C:/codex/funding-sniper-gemini-v5/tests/test_trade_executor_sell_timeout_recovery.py)
- [`tests/test_trade_executor_market_close_fail.py`](C:/codex/funding-sniper-gemini-v5/tests/test_trade_executor_market_close_fail.py)
- [`tests/test_trade_executor_orderbook_countdown_retry.py`](C:/codex/funding-sniper-gemini-v5/tests/test_trade_executor_orderbook_countdown_retry.py)
- [`tests/test_order_strategies.py`](C:/codex/funding-sniper-gemini-v5/tests/test_order_strategies.py)
- [`tests/test_trade_record_note_persistence.py`](C:/codex/funding-sniper-gemini-v5/tests/test_trade_record_note_persistence.py)

### 13.4 Liquidity Catch

- [`tests/test_lc_analyzer.py`](C:/codex/funding-sniper-gemini-v5/tests/test_lc_analyzer.py)
- [`tests/test_lc_heatmap.py`](C:/codex/funding-sniper-gemini-v5/tests/test_lc_heatmap.py)
- [`tests/test_lc_observer.py`](C:/codex/funding-sniper-gemini-v5/tests/test_lc_observer.py)
- [`tests/test_lc_executor.py`](C:/codex/funding-sniper-gemini-v5/tests/test_lc_executor.py)
- [`tests/test_task_manager_lc.py`](C:/codex/funding-sniper-gemini-v5/tests/test_task_manager_lc.py)
- [`tests/test_main_lc_observer_integration.py`](C:/codex/funding-sniper-gemini-v5/tests/test_main_lc_observer_integration.py)

### 13.5 Spread analytics and execution

- [`tests/test_spread_monitor.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_monitor.py)
- [`tests/test_spread_aggregator.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_aggregator.py)
- [`tests/test_spread_event_tracker.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_event_tracker.py)
- [`tests/test_spread_metrics.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_metrics.py)
- [`tests/test_spread_symbol_matcher.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_symbol_matcher.py)
- [`tests/test_spread_providers.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_providers.py)
- [`tests/test_spread_history_providers.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_history_providers.py)
- [`tests/test_spread_chart_service.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_chart_service.py)
- [`tests/test_spread_chart_repository.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_chart_repository.py)
- [`tests/test_spread_history_stats.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_history_stats.py)
- [`tests/test_spread_live_bridge.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_live_bridge.py)
- [`tests/test_spread_warm_pool.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_warm_pool.py)
- [`tests/test_spread_repository.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_repository.py)
- [`tests/test_spread_models.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_models.py)
- [`tests/test_spread_execution_service.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_execution_service.py)
- [`tests/test_main_spread_ws_integration.py`](C:/codex/funding-sniper-gemini-v5/tests/test_main_spread_ws_integration.py)
- [`tests/test_spread_phase2_stubs.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_phase2_stubs.py)

### 13.6 Frontend/source contracts

- [`tests/test_frontend_api_clients.py`](C:/codex/funding-sniper-gemini-v5/tests/test_frontend_api_clients.py)
- [`tests/test_frontend_bybit_support.py`](C:/codex/funding-sniper-gemini-v5/tests/test_frontend_bybit_support.py)
- [`tests/test_frontend_spread_scanner.py`](C:/codex/funding-sniper-gemini-v5/tests/test_frontend_spread_scanner.py)
- [`tests/test_spread_frontend_modules.py`](C:/codex/funding-sniper-gemini-v5/tests/test_spread_frontend_modules.py)
- [`tests/test_branding_source_contracts.py`](C:/codex/funding-sniper-gemini-v5/tests/test_branding_source_contracts.py)

### 13.7 App and WS integration

- [`tests/test_ws_router.py`](C:/codex/funding-sniper-gemini-v5/tests/test_ws_router.py)
- [`tests/test_ws_contracts.py`](C:/codex/funding-sniper-gemini-v5/tests/test_ws_contracts.py)
- [`tests/test_main_ws_broadcast.py`](C:/codex/funding-sniper-gemini-v5/tests/test_main_ws_broadcast.py)
- [`tests/test_main_bybit_integration.py`](C:/codex/funding-sniper-gemini-v5/tests/test_main_bybit_integration.py)
- [`tests/test_logging_context.py`](C:/codex/funding-sniper-gemini-v5/tests/test_logging_context.py)

## 14. Extension Points

Common extension seams already present in the codebase:

- add WS commands by extending [`backend/ws/handlers`](C:/codex/funding-sniper-gemini-v5/backend/ws/handlers), [`backend/ws/contracts`](C:/codex/funding-sniper-gemini-v5/backend/ws/contracts), and the router map in [`backend/main.py`](C:/codex/funding-sniper-gemini-v5/backend/main.py)
- add exchange support by implementing provider/adapter contracts in [`backend/core/exchanges`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges)
- add spread analytics by extending `SpreadMonitor`, `SpreadChartService`, and `SpreadRepository`
- add spread execution behavior by extending `SpreadExecutionService` and spread WS contracts
- add frontend feature slices through the per-tab controller pattern in [`frontend/js`](C:/codex/funding-sniper-gemini-v5/frontend/js)

## 15. Hotspots and Care Areas

Files that should be treated carefully:

- [`backend/main.py`](C:/codex/funding-sniper-gemini-v5/backend/main.py)
  - composition root and many runtime cross-links

- [`backend/executor/trade_executor.py`](C:/codex/funding-sniper-gemini-v5/backend/executor/trade_executor.py)
  - timing-sensitive T0 logic

- [`backend/executor/lc_executor.py`](C:/codex/funding-sniper-gemini-v5/backend/executor/lc_executor.py)
  - multi-phase strategy lifecycle

- [`backend/core/exchanges/binance.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/binance.py)
  - latency-sensitive order path and reconciliation

- [`backend/core/exchanges/bybit.py`](C:/codex/funding-sniper-gemini-v5/backend/core/exchanges/bybit.py)
  - WS/REST interplay and trading semantics

- [`backend/core/spread_monitor.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_monitor.py)
  - spread discovery, event persistence, overview quality

- [`backend/core/spread_live_bridge.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_live_bridge.py)
  - selected-symbol state, freshness, reconnect behavior

- [`backend/core/spread_execution.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_execution.py)
  - active position lifecycle, PnL, recovery, terminal-state correctness

- [`frontend/js/spread-scanner.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/spread-scanner.js)
  - the heaviest frontend orchestration file in the project

## 16. Recommended Reading Order for a New Engineer or Agent

For quick onboarding:

1. [`AI_AGENT_PROJECT_DESCRIPTION.md`](C:/codex/funding-sniper-gemini-v5/AI_AGENT_PROJECT_DESCRIPTION.md)
2. [`docs/PROJECT_REFERENCE.md`](C:/codex/funding-sniper-gemini-v5/docs/PROJECT_REFERENCE.md)
3. [`backend/main.py`](C:/codex/funding-sniper-gemini-v5/backend/main.py)
4. [`backend/storage/database.py`](C:/codex/funding-sniper-gemini-v5/backend/storage/database.py)
5. The contour you intend to modify:
   - funding: [`backend/core/funding_monitor.py`](C:/codex/funding-sniper-gemini-v5/backend/core/funding_monitor.py), [`backend/executor/trade_executor.py`](C:/codex/funding-sniper-gemini-v5/backend/executor/trade_executor.py)
   - LC: [`backend/core/lc_observer.py`](C:/codex/funding-sniper-gemini-v5/backend/core/lc_analyzer.py), [`backend/executor/lc_executor.py`](C:/codex/funding-sniper-gemini-v5/backend/executor/lc_executor.py)
   - spread analytics: [`backend/core/spread_monitor.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_monitor.py), [`backend/core/spread_live_bridge.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_live_bridge.py), [`backend/core/spread_chart_service.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_chart_service.py)
   - spread execution: [`backend/core/spread_execution.py`](C:/codex/funding-sniper-gemini-v5/backend/core/spread_execution.py), [`backend/storage/spread_repository.py`](C:/codex/funding-sniper-gemini-v5/backend/storage/spread_repository.py), [`frontend/js/spread-scanner.js`](C:/codex/funding-sniper-gemini-v5/frontend/js/spread-scanner.js)

If this document and the code disagree, trust the code.
