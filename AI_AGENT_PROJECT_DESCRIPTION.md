# sniper-v4: Full Technical Project Description for an AI Agent

Last updated: 2026-04-19

## 1. What This Repository Is

This repository is a single-process crypto trading and analytics terminal built around one `aiohttp` backend, one SQLite database, one browser frontend, and one shared WebSocket gateway.

Historically the system started as a funding-rate execution tool and later grew into a multi-domain trading workstation with four major contours:

1. Auth and app shell
2. Funding monitoring and timed funding execution
3. Liquidity Catch (`LC`) as a Binance-only strategy
4. Spread Scanner as a cross-exchange analytics and live spread monitoring contour

The current branding visible in startup logs and UI is `sniper-v4`, but much of the code still uses the older historical naming around "funding sniper". That is normal for this codebase.

This is not a microservice architecture.

It is a modular monolith with:

- one Python process
- one `aiohttp` app
- one SQLite file in `data/sniper.db`
- one JWT auth model
- one WebSocket endpoint `/ws`
- one vanilla JS frontend
- several long-lived domain services inside the same runtime


## 2. Primary Goal of This Document

This file is meant to onboard another AI agent quickly and safely.

It should answer:

- what the project does
- what modules exist
- how the modules interact
- which flows are critical
- where state lives
- which files are hot spots
- what has already been refactored
- what assumptions must not be broken

If the code and this document ever disagree, trust the code.


## 3. High-Level Architecture

### 3.1 Main Runtime Layers

The runtime is organized into these layers:

1. Composition root
   - `backend/main.py`
   - creates the app, wires dependencies, defines startup/shutdown, HTTP routes, WebSocket gateway

2. Transport and contracts
   - `backend/ws/router.py`
   - `backend/ws/handlers/*`
   - `backend/ws/contracts/*`
   - frontend `frontend/js/ws.js`
   - frontend `frontend/js/api/*`

3. Domain services
   - `backend/core/*`
   - funding monitor
   - LC analyzers/observers
   - spread monitor/chart/live bridge/warm pool

4. Execution layer
   - `backend/executor/*`
   - task manager
   - timed funding executor
   - liquidity catch executor

5. Persistence layer
   - `backend/storage/*`
   - SQLite schema
   - encryption of API keys
   - trade history
   - funding-event observations
   - spread analytics data

6. UI shell
   - `frontend/index.html`
   - `frontend/js/*.js`
   - `frontend/css/style.css`


### 3.2 Main Domain Boundaries

There are three real business domains plus auth/app shell:

1. Funding
   - periodic funding-rate polling
   - timed T0 task creation and execution
   - post-trade persistence and notifications

2. Liquidity Catch
   - Binance-only execution strategy
   - historical event analysis
   - heatmap-based ladder placement
   - blackout, reconciliation, management

3. Spread
   - cross-exchange symbol matching
   - live spread discovery
   - historical chart generation
   - selected-symbol live WS bridge
   - warm shortlist handoff layer

4. Auth / settings / shell
   - JWT
   - login/register
   - API key storage
   - Telegram settings
   - frontend tab shell

Important rule: these contours share infrastructure, but should not be conceptually merged.


## 4. Repository Layout

### 4.1 Root

- `run.py`
  Thin launcher that adds `backend/` to `sys.path`, builds the app, and runs `aiohttp`.

- `AI_AGENT_PROJECT_DESCRIPTION.md`
  This file.

- `README.md`
  Human quick-start overview.

- `data/`
  Mutable runtime files:
  - SQLite DB
  - master key
  - rotating logs

- `docs/superpowers/`
  Internal specs and plans created during recent refactors:
  - modular monolith split
  - spread monitoring latency
  - T0 clock safety


### 4.2 Backend

- `backend/main.py`
  Composition root, startup/shutdown, HTTP endpoints, WebSocket gateway, initial payloads, Telegram command wiring, runtime globals.

- `backend/config.py`
  Environment-driven defaults for server, trading, spread, timing, Telegram.

- `backend/app_context.py`
  Lightweight dependency container passed into WS handlers.

- `backend/auth/`
  Auth manager and middleware.

- `backend/core/`
  Domain logic and exchange-related services.

- `backend/executor/`
  Trade execution workflows and task lifecycle.

- `backend/storage/`
  DB schema, repositories, models, encrypted secrets.

- `backend/notifier/`
  Telegram notifier.

- `backend/ws/`
  Router, handlers, and response-contract builders.


### 4.3 Frontend

- `frontend/index.html`
  Main authenticated app shell with all tabs.

- `frontend/login.html`
  Login page.

- `frontend/js/ws.js`
  Shared WebSocket transport with request/response correlation.

- `frontend/js/api/*`
  Domain-level request helpers.

- `frontend/js/funding.js`
  Funding tab controller.

- `frontend/js/trading.js`
  Task creation/execution tab controller.

- `frontend/js/history.js`
  Trade history/logs tab controller.

- `frontend/js/settings.js`
  Settings/API keys/Telegram/password tab controller.

- `frontend/js/spread-scanner.js`
  Spread tab orchestration shell.

- `frontend/js/spread/*`
  Split spread helpers:
  - state
  - data
  - chart controller
  - view rendering

- `frontend/js/spread-chart.js`
  ECharts wrapper for spread visualization.

- `frontend/assets/sniper-v4-favicon.svg`
  Current favicon.


### 4.4 Tests

The repo has more than 50 test files in `tests/`.

They are a mix of:

- unit tests
- integration tests
- source-contract tests for frontend code
- WS contract tests
- exchange adapter tests
- latency/safety tests around T0 and spread live behavior

The tests are important. This repo already uses tests as design contracts for behavior-sensitive areas.


## 5. Startup and Shutdown Lifecycle

Startup lives in `backend/main.py:on_startup`.

### 5.1 Startup sequence

1. Configure logging
   - console logging
   - rotating file logging to `data/app.log`
   - exchange-aware timestamps through `ExchangeAwareFormatter`

2. Initialize storage
   - `KeyVault` for encrypted credentials
   - `Database.connect()` opens SQLite and applies schema/migrations

3. Initialize auth
   - `AuthManager`
   - `ensure_default_user()` bootstraps admin if DB is empty

4. Create exchange adapters
   - `BinanceAdapter`
   - `BybitAdapter`
   - load saved API keys from DB if present
   - connect adapters

5. Create funding stack
   - `FundingMonitor`
   - `FundingObservationService`
   - subscribe funding update callbacks
   - start funding monitor immediately

6. Create trading stack
   - `TaskManager`
   - attach log callback
   - attach status callback
   - attach live funding lookup callback

7. Create spread stack
   - `SpreadRepository`
   - `SpreadMonitor`
   - `SpreadWarmPool`
   - `SpreadChartService`
   - `SpreadLiveBridge`

8. Create Telegram notifier
   - load settings from DB
   - register commands
   - start bot if configured

9. Build `AppContext`
   - shared runtime container for WS handlers

10. Create WS router lazily on first use


### 5.2 Shutdown sequence

Shutdown lives in `backend/main.py:on_shutdown`.

It stops:

- notifier
- funding monitor
- LC observation service
- spread monitor
- spread live bridge
- exchange adapters
- DB connection


## 6. Configuration Model

Configuration is in `backend/config.py`.

### 6.1 Core groups

- server
  - `HOST`
  - `PORT`

- security
  - `JWT_SECRET`
  - bootstrap admin defaults

- trading
  - `WARMUP_SECONDS`
  - `ORDER_TIMEOUT_SECONDS`
  - `FUNDING_POLL_INTERVAL`
  - `BINANCE_RECV_WINDOW_MS`
  - `AGGRESSIVE_ENTRY_MODE`

- spread
  - `DEFAULT_SPREAD_THRESHOLD_PCT`
  - `SPREAD_MONITOR_INTERVAL_SECONDS`
  - `SPREAD_UI_REFRESH_SECONDS`
  - `SPREAD_NEAR_ZERO_CONVERGENCE_PCT`
  - `SPREAD_LIVE_THROTTLE_MS`
  - `SPREAD_WARM_POOL_MAX_SYMBOLS`

- T0 safety
  - `T0_CLOCK_SYNC_SAMPLES`
  - `T0_CLOCK_SYNC_SAMPLE_SPACING_MS`
  - `T0_MAX_SYNC_RTT_MS`
  - `T0_MAX_CLOCK_UNCERTAINTY_MS`
  - `T0_EARLY_ENTRY_SAFETY_MARGIN_MS`

- Telegram
  - `TELEGRAM_BOT_TOKEN`
  - `TELEGRAM_CHAT_ID`


### 6.2 Persistent mutable settings in DB

The DB also stores mutable runtime settings such as:

- exchange API keys
- Telegram token/chat ID
- Telegram alert timing
- spread threshold


## 7. Transport Model

### 7.1 HTTP endpoints

The backend exposes:

- `POST /api/login`
- `POST /api/register`
- `GET /ws`
- static frontend files


### 7.2 WebSocket model

The frontend uses one shared WebSocket connection.

Authentication:

- either token in query param
- or first message of type `auth`

After successful auth, the server sends one `init` payload containing:

- funding state
- spread state
- exchange status
- active tasks


### 7.3 WS router architecture

The older giant WS switch in `main.py` was split into:

- `backend/ws/router.py`
- `backend/ws/handlers/funding.py`
- `backend/ws/handlers/trading.py`
- `backend/ws/handlers/history.py`
- `backend/ws/handlers/settings.py`
- `backend/ws/handlers/spread.py`

Contracts are built via:

- `backend/ws/contracts/common.py`
- `backend/ws/contracts/funding.py`
- `backend/ws/contracts/trading.py`
- `backend/ws/contracts/history.py`
- `backend/ws/contracts/settings.py`
- `backend/ws/contracts/spread.py`


### 7.4 Supported WS command types

Current routed command families:

Funding:

- `get_funding`
- `set_threshold`
- `refresh_funding`

Trading:

- `create_task`
- `start_task`
- `stop_task`
- `emergency_stop`
- `get_active_tasks`

History:

- `get_history`
- `get_logs`

Settings:

- `save_api_keys`
- `get_exchanges_status`
- `delete_api_keys`
- `save_telegram`
- `test_telegram`
- `get_settings`
- `change_password`
- `get_connection_status`

Spread:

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


## 8. Auth and Security

Auth lives in:

- `backend/auth/manager.py`
- `backend/auth/middleware.py`

### 8.1 AuthManager responsibilities

- hash passwords with `bcrypt`
- verify passwords
- create JWT tokens
- decode JWT tokens
- register users
- login users
- change password
- ensure bootstrap admin user exists


### 8.2 Security model

- JWT required for app use
- WebSocket token validation via `verify_ws_token`
- API keys stored encrypted with `KeyVault`
- middleware protects authenticated routes

This is a local-trading terminal style security model, not a multi-tenant cloud SaaS model.


## 9. Persistence Layer

Persistence lives in:

- `backend/storage/database.py`
- `backend/storage/models.py`
- `backend/storage/spread_models.py`
- `backend/storage/spread_repository.py`
- `backend/storage/crypto.py`


### 9.1 KeyVault

`KeyVault` encrypts and decrypts secrets stored in SQLite.

Used primarily for:

- exchange API keys
- Telegram credentials


### 9.2 Core DB tables

`database.py` defines and migrates these important tables:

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


### 9.3 Core models

`storage/models.py` contains:

- `FundingRate`
- `OrderBookSnapshot`
- `OrderResult`
- `TradeTask`
- `TradeRecord`
- `LogEntry`
- `FundingEventObservation`

It also defines enums used widely across the project:

- `TradeStatus`
- `TaskState`
- `EntryStrategy`
- `OrderSide`

Important `TaskState` values:

- `IDLE`
- `MONITORING`
- `WARMUP`
- `EXECUTING`
- `ARMED`
- `TRIGGERED`
- `WAITING_FILL`
- `PENDING_ENTRY`
- `IN_POSITION`
- `PENDING_EXIT`
- `CLOSING`
- `DONE`
- `ERROR`
- LC-specific:
  - `ANALYZING`
  - `HEATMAP`
  - `LADDER_PLACED`
  - `BLACKOUT`
  - `MANAGING`
  - `RECONCILING`


### 9.4 Spread persistence models

`storage/spread_models.py` defines:

- `SpreadSnapshot`
- `SpreadSignalState`
- `SpreadTradeProfile`
- `SpreadCandle`
- `SpreadExchangeCandle`


### 9.5 SpreadRepository responsibilities

`storage/spread_repository.py` owns:

- active symbol map upserts and reads
- spread candle upserts and reads
- spread event persistence and queries
- spread trade profile persistence
- exchange candle cache upserts and reads
- threshold storage


## 10. Exchange Adapter Layer

Exchange abstraction starts in `backend/core/exchange_base.py`.

### 10.1 ExchangeAdapter contract

Each adapter is expected to support:

REST:

- funding rates
- exchange info
- leverage/margin setup

Latency-sensitive channels:

- orderbook WS
- user data WS
- limit order placement
- order cancellation
- market close

Optional hooks:

- order status query
- symbol exposure query
- trading channel prewarm
- emergency flatten


### 10.2 Live trading adapters currently wired

At runtime, the backend currently wires:

- `core/exchanges/binance.py`
- `core/exchanges/bybit.py`

These are the main trading adapters.


### 10.3 Spread market/history providers

For spread discovery/history there are provider-style modules:

- `binance_spread_provider.py`
- `bybit_spread_provider.py`
- `okx_spread_provider.py`
- `mexc_spread_provider.py`
- `bitget_spread_provider.py`
- `bingx_spread_provider.py`

History providers:

- `binance_spread_history_provider.py`
- `bybit_spread_history_provider.py`

Base classes:

- `spread_market_provider_base.py`
- `spread_history_provider_base.py`

Important nuance:

- provider modules for additional exchanges exist
- but the current main runtime wires Binance and Bybit for live trading
- spread history/chart flow is also centered on Binance and Bybit


## 11. Funding Domain

Funding logic centers on:

- `core/funding_monitor.py`
- `executor/task_manager.py`
- `executor/trade_executor.py`
- `main.py` callbacks and Telegram handlers


### 11.1 FundingMonitor

Responsibilities:

- poll connected exchanges every `FUNDING_POLL_INTERVAL`
- collect negative funding rates
- filter by threshold
- cache latest results
- expose current funding state
- notify subscribers

Subscribers include:

- UI update broadcaster
- funding observation service
- Telegram alert logic


### 11.2 Funding task lifecycle

Typical flow:

1. UI or Telegram creates task
2. `TaskManager.create_task()` validates payload and creates `TradeTask`
3. `TaskManager.start_task()` chooses executor
4. standard funding strategy uses `TradeExecutor`
5. executor runs end-to-end
6. result is optionally reconciled with exchange income history
7. result is saved in `trades`
8. UI and history are updated


### 11.3 TradeExecutor

`executor/trade_executor.py` is the most timing-sensitive funding execution module.

Responsibilities:

- subscribe to orderbook and user data
- manage order placement/cancel/fill state
- warm up before T0
- arm execution around target time
- place entry
- wait for fill / fallback / close
- build `TradeRecord`
- emit logs and status updates


### 11.4 T0 clock safety

This area was recently hardened.

Current logic:

- gather multiple clock sync samples before T0
- compute:
  - `median_offset_ms`
  - `safe_offset_ms`
  - `sync_rtt_ms`
  - `clock_uncertainty_ms`
- use conservative `safe_offset_ms` for wait path
- gate bad clock quality via:
  - sample count
  - RTT
  - uncertainty

Purpose:

- reduce early-entry risk before exchange-side T0
- avoid negative funding accidents caused by submitting too early


### 11.5 TaskManager

Responsibilities:

- hold active tasks in memory
- create tasks
- start tasks
- stop tasks
- emergency stop all
- instantiate the correct executor by strategy
- save completed trade results
- push log/status updates to UI

Executor routing:

- strategies `A/B/C/D` -> `TradeExecutor`
- strategy `L` -> `LiquidityCatchExecutor`


## 12. Liquidity Catch Domain

LC is a dedicated strategy contour, not a minor mode of the funding executor.

Main files:

- `core/lc_analyzer.py`
- `core/lc_heatmap.py`
- `core/lc_observer.py`
- `executor/lc_executor.py`
- `executor/lc_state.py`


### 12.1 LC purpose

LC is a Binance-only strategy designed to buy into a predicted pre-funding drop using ladder placement and then manage the resulting shadow/real position.


### 12.2 Historical analysis

`FundingEventAnalyzer` in `lc_analyzer.py` looks at stored historical funding-event observations and estimates:

- expected drop behavior
- confidence
- relevant event subsets

This analysis feeds qualification logic for a future LC trade.


### 12.3 Funding observation service

`core/lc_observer.py` contains:

- `FundingEventObserver`
- `FundingObservationService`

Responsibilities:

- detect qualifying negative funding events
- subscribe to public trade tape around T0
- collect pre/post-T0 trade data
- compute low/rebound metrics for 5s/15s/30s/60s windows
- persist `FundingEventObservation`

This is the historical data source for later LC analysis.


### 12.4 Heatmap logic

`lc_heatmap.py` provides:

- `LocalOrderbook`
- `HeatmapAnalyzer`

Purpose:

- build a local orderbook state
- identify zones/liquidity structure for ladder planning


### 12.5 LC executor phases

`LiquidityCatchExecutor` runs a multi-phase workflow:

1. analysis
2. warmup
3. qualification
4. ladder placement
5. blackout
6. reconciliation
7. management
8. post-trade cleanup

It maintains more internal state than standard funding execution:

- ladder orders
- shadow position
- local orderbook
- market trade feed
- diff-depth feed
- blackout protection
- background warmup/retry tasks

This module is one of the higher-risk executors in the repo because it owns both market-microstructure input and strategy-state transitions.


## 13. Spread Domain

Spread logic lives primarily in:

- `core/spread_symbol_matcher.py`
- `core/spread_aggregator.py`
- `core/spread_event_tracker.py`
- `core/spread_metrics.py`
- `core/spread_monitor.py`
- `core/spread_chart_service.py`
- `core/spread_live_bridge.py`
- `core/spread_warm_pool.py`
- `storage/spread_repository.py`
- `ws/handlers/spread.py`
- frontend spread modules


### 13.1 Conceptual model

The spread subsystem has three distinct subproblems:

1. discovery
   - find cross-exchange spread opportunities

2. historical analytics
   - persist candles/events
   - render chart/history/statistics

3. selected-symbol live state
   - real-time orderbook/tradeable spread updates for one chosen symbol


### 13.2 Spread metrics

`spread_metrics.py` defines core formulas:

- raw spread
- executable spread long Binance / short Bybit
- executable spread long Bybit / short Binance

These are used everywhere:

- monitor
- chart service
- live bridge
- UI rendering


### 13.3 Symbol matching

`SpreadSymbolMatcher` and `SpreadSymbolRegistry` build a canonical symbol universe across exchanges.

Persistence target:

- `spread_symbol_map`


### 13.4 SpreadMonitor

`SpreadMonitor` is the discovery service.

Responsibilities:

- load tradable symbol universe from providers
- periodically fetch all market snapshots from Binance and Bybit
- compute raw and executable spreads
- update in-memory latest snapshots
- aggregate snapshots into spread candles
- track event qualification via `SpreadEventTracker`
- persist qualified events and candles
- expose:
  - qualified overview
  - live overview
  - symbol details
  - history
  - top candidates
  - latest snapshot for seeding

Important runtime behavior:

- monitor is constructed at startup
- it is lazy-started by `start_spread_scanner`
- current backend poll cadence default is `2.0s`


### 13.5 SpreadEventTracker

This module tracks active spread events and qualification duration logic.

It is the state machine behind:

- when a spread is merely live
- when it becomes threshold-qualified
- duration / convergence metrics


### 13.6 SpreadAggregator

This module consumes live snapshots and produces candle buckets for spread analytics timeframes.


### 13.7 SpreadChartService

This service serves chart requests for a selected canonical symbol.

Responsibilities:

- normalize chart window and resolution
- resolve canonical symbol mapping
- ensure exchange candle cache coverage through history providers
- fetch missing exchange candles when cache is incomplete
- merge Binance and Bybit price series
- compute raw and executable spread series
- compute z-score and standard deviation bands
- return one frontend-ready chart payload

The chart service is not the same as the live bridge.
It is a historical/windowed data service.


### 13.8 SpreadLiveBridge

This service is the selected-symbol live feed owner.

Responsibilities:

- connect orderbook streams for both exchanges
- optionally connect market trades streams
- seed initial state from a snapshot provider
- maintain live quote/trade state
- compute live raw/executable/display spread
- publish throttled live updates
- reconnect on stream drop
- mark state as stale if quotes age out

Important constraints:

- selected-symbol only
- current default throttle is `75ms` when constructed in `main.py`
- this is separate from discovery scanning


### 13.9 SpreadWarmPool

This module was recently added as a bounded warm handoff layer.

Responsibilities:

- keep a shortlist of top spread candidates by absolute spread magnitude
- pin currently selected symbol into shortlist even if its rank drops
- cache warm seed snapshots for shortlist symbols
- provide `get_seed_snapshot()` to `SpreadLiveBridge`

Important current limitation:

- it is a seed-cache and shortlist manager
- it does not yet maintain its own always-on background WS subscriptions per shortlist symbol
- so it improves cold-start seeding, but is not yet a full multi-symbol live pool


### 13.10 Spread WS handlers

`ws/handlers/spread.py` owns transport-level spread behavior.

Responsibilities:

- build runtime overview payload
- start and stop scanner
- connect and disconnect selected-symbol live WS
- serve chart/history/details/settings
- update warm pool on overview and selected-symbol connect


### 13.11 Current spread latency state

After recent work:

- backend scanner cadence is faster
- selected-symbol reconnect happens before detail/chart reload in the UI
- live bridge publishes more frequently
- warm pool can hand off seed snapshots

Still true:

- frontend overview refresh timer remains time-based in JS
- selected-symbol semantics are explicit, not automatic trading
- the spread trading dock is still a shell / preparation layer, not a fully implemented spread execution engine


## 14. Frontend Architecture

The frontend is a vanilla JS tabbed shell.


### 14.1 App shell

`frontend/js/app.js`:

- checks auth token
- initializes all modules
- starts shared WS transport
- switches tabs
- keeps UTC clock updated


### 14.2 WebSocket client

`frontend/js/ws.js`:

- opens `/ws`
- authenticates via token
- reconnects with backoff
- supports broadcast handlers
- supports request/response with `request_id`

It is the central transport. Domain modules should not duplicate raw socket logic.


### 14.3 Domain API wrappers

`frontend/js/api/*` provide domain-specific request helpers:

- `funding-api.js`
- `trading-api.js`
- `history-api.js`
- `settings-api.js`
- `spread-api.js`

These wrap `WS.request(...)` and isolate message names from tab modules.


### 14.4 Funding tab

`frontend/js/funding.js`:

- listens to `funding_update` and `init`
- renders sortable funding table
- applies funding threshold
- refreshes funding on demand
- renders countdown to next funding time


### 14.5 Trading tab

`frontend/js/trading.js`:

- task form handling
- create/start task flow
- emergency stop
- active tasks rendering
- log window
- LC-specific panel controls
- reacts to:
  - `task_created`
  - `task_started`
  - `task_stopped`
  - `trade_status`
  - `log_entry`
  - `active_tasks`
  - `init`


### 14.6 History tab

`frontend/js/history.js` loads saved trade history and logs from the backend.


### 14.7 Settings tab

`frontend/js/settings.js` owns:

- API key save/delete
- exchange connection status
- Telegram save/test
- general settings
- password change


### 14.8 Spread tab

`frontend/js/spread-scanner.js` is still the spread tab orchestration shell.

It coordinates:

- overview loading
- view mode switching
- symbol selection
- details and chart loading
- chart controls
- live WS connect/disconnect
- trade dock shell
- auto-refresh

Internally it delegates part of the logic to:

- `spread/spread-state.js`
- `spread/spread-data.js`
- `spread/spread-chart-controller.js`
- `spread/spread-view.js`

Chart rendering is handled by `frontend/js/spread-chart.js` using local ECharts.


## 15. Notifications and Telegram

Telegram logic lives in `backend/notifier/telegram.py` plus command wiring in `main.py`.

Handled bot commands include:

- `/status`
- `/tasks`
- `/cancel`
- `/cancel_all`
- `/task`

The notifier is integrated with:

- funding alert timing
- task creation/status reporting
- general runtime status


## 16. Logging Model

Logging is important in this codebase.

Key properties:

- console + file output
- exchange-aware timestamps when possible
- task logs are forwarded to UI
- trading and LC flows produce dense operational logs
- recent safety/latency work added explicit diagnostics for:
  - T0 clock sync
  - clock quality
  - spread live connection state
  - warm handoff behavior

Runtime file log:

- `data/app.log`


## 17. Tests and Verification Strategy

The test suite is a major architectural asset.

Important clusters:

- auth
  - `test_auth_manager.py`
  - `test_auth_middleware.py`

- exchange adapters
  - Binance WS/public/signature tests
  - Bybit trading/private WS/market data/emergency flatten tests

- funding/trading
  - `test_task_manager.py`
  - `test_trade_executor_*`
  - `test_order_strategies.py`

- LC
  - `test_lc_analyzer.py`
  - `test_lc_executor.py`
  - `test_lc_heatmap.py`
  - `test_lc_observer.py`

- spread backend
  - `test_spread_monitor.py`
  - `test_spread_live_bridge.py`
  - `test_spread_chart_service.py`
  - `test_spread_repository.py`
  - `test_spread_warm_pool.py`
  - `test_spread_symbol_matcher.py`
  - `test_spread_metrics.py`

- WS contracts / routing
  - `test_ws_router.py`
  - `test_ws_contracts.py`
  - `test_main_spread_ws_integration.py`
  - `test_main_ws_broadcast.py`
  - `test_main_settings_security.py`

- frontend source-contracts
  - `test_frontend_api_clients.py`
  - `test_frontend_spread_scanner.py`
  - `test_spread_frontend_modules.py`
  - `test_branding_source_contracts.py`

There is also `tests/conftest.py`, which inserts `backend/` into `sys.path` and provides a minimal coroutine test runner hook for async pytest functions in this workspace.


## 18. Current Refactor State

This repo has already undergone a partial modularization pass.

What has already improved:

- WS giant dispatch moved into `WsRouter` + domain handlers
- response builders moved into `ws/contracts`
- `AppContext` introduced
- frontend got domain API wrappers
- spread tab started splitting into submodules
- T0 timing got a safer anti-early-entry model
- spread latency got:
  - lower backend scan cadence
  - lower live throttle
  - earlier live reconnect on symbol switch
  - warm shortlist seed handoff

What is still not fully ideal:

- `backend/main.py` is smaller than before, but still a large orchestration file
- `frontend/js/spread-scanner.js` still remains a high-complexity frontend shell
- spread execution is not yet a full trade engine
- additional spread exchange providers exist, but runtime usage is still narrower than their file presence suggests


## 19. Highest-Risk Files and Hot Spots

These are the main "touch carefully" files:

- `backend/main.py`
  - composition root
  - startup ordering
  - WS bootstrap/init payload
  - Telegram command wiring

- `backend/executor/trade_executor.py`
  - T0 timing
  - order lifecycle
  - exchange synchronization
  - early entry risk

- `backend/executor/lc_executor.py`
  - many strategy phases
  - high internal state density
  - background warmup and feed coordination

- `backend/core/exchanges/binance.py`
  - large adapter surface
  - timing-sensitive trading logic
  - multiple WS channels

- `backend/core/exchanges/bybit.py`
  - same category as Binance, plus time-sync sensitivity

- `frontend/js/spread-scanner.js`
  - still the main spread UI orchestrator
  - easy place for regressions between overview/chart/live states


## 20. Extension Points

### 20.1 Adding a new WS/API behavior

Typical backend path:

1. add contract builder if needed in `backend/ws/contracts/*`
2. add handler in `backend/ws/handlers/*`
3. register route in `main.py:get_ws_router()`
4. add frontend API wrapper in `frontend/js/api/*`
5. consume it from the relevant tab/module
6. add tests


### 20.2 Adding a new trading strategy

Typical path:

1. extend `EntryStrategy` if needed
2. create executor logic in `backend/executor/*`
3. route from `TaskManager.start_task()`
4. surface payload fields through UI and WS contracts
5. add lifecycle/status tests


### 20.3 Adding a new spread exchange provider

Typical path:

1. implement `SpreadMarketProviderBase`
2. optionally implement `SpreadHistoryProviderBase`
3. extend symbol mapping persistence fields if required
4. wire provider into runtime only if truly needed
5. update tests for provider behavior and symbol matching


### 20.4 Adding a new frontend tab

Typical path:

1. add tab shell in `frontend/index.html`
2. add controller JS module
3. initialize module in `app.js`
4. add API wrapper if needed
5. add source-contract tests


## 21. Recommended Reading Order for a New AI Agent

If an AI agent needs to start making changes quickly, read in this order:

1. `backend/main.py`
2. `backend/config.py`
3. `backend/app_context.py`
4. `backend/ws/router.py`
5. `backend/ws/handlers/*`
6. `backend/storage/models.py`
7. `backend/storage/database.py`
8. the specific domain files relevant to the task:
   - funding: `core/funding_monitor.py`, `executor/task_manager.py`, `executor/trade_executor.py`
   - LC: `executor/lc_executor.py`, `core/lc_analyzer.py`, `core/lc_observer.py`
   - spread: `core/spread_monitor.py`, `core/spread_chart_service.py`, `core/spread_live_bridge.py`, `core/spread_warm_pool.py`
9. frontend transport:
   - `frontend/js/ws.js`
   - `frontend/js/api/*`
10. frontend module for the target domain
11. the matching tests


## 22. Working Assumptions an AI Agent Should Respect

1. Do not collapse Funding, LC, and Spread into one conceptual feature.
   They share infrastructure, not business semantics.

2. Treat `TradeExecutor` and exchange adapters as timing-sensitive code.
   Small changes can alter execution behavior materially.

3. Treat `SpreadLiveBridge` as selected-symbol-only unless you are intentionally redesigning it.

4. Treat the test suite as a contract, not decoration.

5. Respect DB-backed settings and encrypted key storage.

6. Be careful with startup ordering in `main.py`.
   Some services depend on earlier wiring.

7. Prefer adding new logic behind existing seams:
   - WS handler
   - service
   - repository
   - API wrapper
   rather than patching behavior ad hoc in many places.


## 23. Short Operational Summary

If you need the project in one paragraph:

`sniper-v4` is a Python `aiohttp` trading workstation with JWT auth, SQLite persistence, exchange adapters for Binance and Bybit, one shared WebSocket gateway, a vanilla JS frontend, a funding-rate execution engine, a separate Binance-only Liquidity Catch strategy, and a cross-exchange Spread Scanner with historical analytics plus selected-symbol live monitoring. The codebase is already partially modularized around WS handlers/contracts and spread/funding/LC service boundaries, but `main.py`, the exchange adapters, and the two main executors remain the most sensitive parts of the system.
