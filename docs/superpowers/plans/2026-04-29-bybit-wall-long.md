# Bybit Wall Long Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` if the user explicitly authorizes subagents, otherwise use `superpowers:executing-plans` and execute task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a Bybit-only `W` strategy that opens a long on the post-funding down flush when a normalized lower bid wall appears, manages the position with wall/flow/SDK guards, and exposes simple UI controls.

**Architecture:** Keep current task/executor model. Add Bybit depth-50 market data support, a small wall detector, an optional adaptive SDK bridge, and a dedicated executor routed from `TaskManager` for strategy `W`.

**Tech Stack:** Python asyncio/aiohttp backend, existing Bybit V5 exchange adapter, SQLite task model, vanilla JS frontend, pytest.

---

## Current Constraints

- Current Bybit orderbook stream uses `orderbook.1`, which only gives top of book. `W` needs `orderbook.50` to detect walls inside 0-1 percent below mid and to log the upper/lower corridor.
- Entry must be fast and bounded: allowed from `T0` to `T0 + 250ms`.
- Baseline starts 20 seconds before `T0`; normalization uses average bid level size in the 0-1 percent band below mid.
- A valid lower wall requires bid size at least `2.5x` baseline.
- Entry order should be marketable IOC limit, not a pure market order and not a passive limit.
- Stop distance must not exceed real funding percent.
- Danger window is 2 seconds after `T0`.
- Position timeout is 15 seconds, but profitable positions may be managed by wall and SDK/flow instead of being blindly cut at 2 seconds.
- Adaptive SDK should be optional from UI: `off`, `log_only`, `guard`. Default: `log_only`.

## Target File Map

- `backend/storage/models.py`
  - Add `EntryStrategy.W`.
  - Add W config fields to `TradeTask`.
- `backend/core/exchanges/bybit.py`
  - Add depth-50 orderbook stream support.
  - Include trade quantity in public trade callbacks.
  - Add IOC limit order capability.
- `backend/core/wall_strategy.py`
  - New pure detector/state helpers for baseline, lower wall, corridor, stop, and exits.
- `backend/core/adaptive_bridge.py`
  - New adapter around `adaptive-sdk`, with safe no-op behavior when disabled.
- `backend/executor/bybit_wall_executor.py`
  - New W executor.
- `backend/executor/task_manager.py`
  - Route W tasks to the W executor and validate Bybit-only strategy.
- `backend/ws/handlers/trading.py`
  - Parse W settings from create-task payload.
- `frontend/index.html`
  - Add W strategy option and settings controls.
- `frontend/js/trading.js`
  - Add W payload handling, defaults, visibility, task rendering.
- Tests:
  - `tests/test_bybit_orderbook_depth50.py`
  - `tests/test_bybit_wall_detector.py`
  - `tests/test_adaptive_bridge.py`
  - `tests/test_bybit_wall_executor.py`
  - `tests/test_task_manager_wall_strategy.py`
  - `tests/test_frontend_wall_strategy.py`

## Data Model And Defaults

Add these fields to `TradeTask` with conservative defaults:

- `wall_baseline_seconds: float = 20.0`
- `wall_entry_window_ms: int = 250`
- `wall_danger_window_seconds: float = 2.0`
- `wall_position_timeout_seconds: float = 15.0`
- `wall_baseline_band_pct: float = 1.0`
- `wall_min_bid_multiplier: float = 2.5`
- `wall_ioc_offset_pct: float = 0.03`
- `wall_min_drop_pct: float = 0.0`
- `wall_sdk_mode: str = "log_only"` where valid values are `off`, `log_only`, `guard`

Use existing `ff_pct` as the maximum allowed adverse stop distance when it is more restrictive than funding, or introduce `wall_max_stop_pct` only if the current UI semantics become confusing during implementation.

## Task 1: Add Strategy W To Models And Task Routing

- [ ] Write a failing test in `tests/test_task_manager_wall_strategy.py`.
  - Assert `EntryStrategy.W` exists.
  - Assert non-Bybit W task is rejected.
  - Assert Bybit W task is accepted and routed to a W executor factory/stub.
- [ ] Run:
  - `python -m pytest tests/test_task_manager_wall_strategy.py -q`
- [ ] Implement in `backend/storage/models.py`.
  - Add enum value `W = "W"`.
  - Add W config fields to `TradeTask.__init__`.
  - Include W fields in `TradeTask.to_dict()`.
- [ ] Implement routing in `backend/executor/task_manager.py`.
  - Add W validation: exchange must be Bybit.
  - Instantiate `BybitWallExecutor` for W.
  - Keep L/L1 route unchanged.
- [ ] Run:
  - `python -m pytest tests/test_task_manager.py tests/test_task_manager_wall_strategy.py -q`
- [ ] Commit checkpoint:
  - `git add backend/storage/models.py backend/executor/task_manager.py tests/test_task_manager_wall_strategy.py`
  - `git commit -m "Add Bybit wall strategy routing"`

## Task 2: Add Bybit Depth-50 Orderbook Stream And IOC Limit Order

- [ ] Write failing tests in `tests/test_bybit_orderbook_depth50.py`.
  - Verify subscribing to `orderbook.50.BTCUSDT`.
  - Verify snapshot and delta update local depth levels.
  - Verify callback receives enough bids/asks, not only best bid/ask.
  - Verify public trades include `quantity`.
  - Verify IOC limit order sends `timeInForce: IOC`.
- [ ] Run:
  - `python -m pytest tests/test_bybit_orderbook_depth50.py -q`
- [ ] Implement in `backend/core/exchanges/bybit.py`.
  - Add a depth snapshot dataclass if current `OrderBookSnapshot` is too narrow.
  - Add `connect_orderbook_depth(symbol, callback, depth=50)` or extend existing method without breaking current callers.
  - Maintain an in-memory book per symbol for Bybit delta updates.
  - Preserve existing `connect_orderbook()` behavior for strategy A/B/C/D.
  - Add `quantity` to `connect_market_trades()` callback.
  - Add `place_ioc_limit_order()` or a `time_in_force` argument to `place_limit_order()`.
- [ ] Run:
  - `python -m pytest tests/test_bybit_market_data.py tests/test_bybit_trading_api.py tests/test_bybit_orderbook_depth50.py -q`
- [ ] Commit checkpoint:
  - `git add backend/core/exchanges/bybit.py tests/test_bybit_orderbook_depth50.py`
  - `git commit -m "Add Bybit depth and IOC support"`

## Task 3: Build Pure Wall Detector

- [ ] Write failing tests in `tests/test_bybit_wall_detector.py`.
  - Baseline averages bid level sizes in 0-1 percent below mid over the pre-T0 sample window.
  - Lower wall is valid only when cluster size is at least `2.5x` baseline.
  - Detector rejects stale or missing depth.
  - Stop price is placed behind lower wall and stop distance is capped by funding percent.
  - Exit signal fires when lower wall disappears.
  - Flow danger signal can be passed through as an exit reason.
- [ ] Run:
  - `python -m pytest tests/test_bybit_wall_detector.py -q`
- [ ] Implement `backend/core/wall_strategy.py`.
  - Keep detector pure and deterministic.
  - Inputs: depth snapshot, T0, config, optional last trade flow/adaptive signal.
  - Outputs: baseline state, entry signal, wall price, stop price, corridor info, exit reason.
  - Avoid exchange calls or sleeps in this module.
- [ ] Run:
  - `python -m pytest tests/test_bybit_wall_detector.py -q`
- [ ] Commit checkpoint:
  - `git add backend/core/wall_strategy.py tests/test_bybit_wall_detector.py`
  - `git commit -m "Add Bybit wall detector"`

## Task 4: Add Adaptive SDK Bridge

- [ ] Write failing tests in `tests/test_adaptive_bridge.py`.
  - `off` mode never blocks and does not require SDK state.
  - `log_only` mode returns analytics but never exits by itself.
  - `guard` mode can emit an exit signal when SDK/flow indicates aggressive continuation down.
  - Bridge maps Bybit public trades into `TradeTick` with quantity.
  - Bridge maps depth/top book into `BookSnapshot`.
- [ ] Run:
  - `python -m pytest tests/test_adaptive_bridge.py -q`
- [ ] Implement `backend/core/adaptive_bridge.py`.
  - Import from `adaptive-sdk` safely.
  - Register symbols lazily.
  - Convert Bybit side semantics into `is_buyer_maker` consistently and document the assumption.
  - Expose a tiny API:
    - `on_trade(event)`
    - `on_book(snapshot)`
    - `state(symbol)`
    - `exit_guard(symbol, context) -> Optional[str]`
  - Fail open in `log_only` if SDK errors, but log the exception.
- [ ] Run:
  - `python -m pytest adaptive-sdk/tests tests/test_adaptive_bridge.py -q`
- [ ] Commit checkpoint:
  - `git add backend/core/adaptive_bridge.py tests/test_adaptive_bridge.py`
  - `git commit -m "Add adaptive SDK bridge"`

## Task 5: Implement Bybit W Executor

- [ ] Write failing tests in `tests/test_bybit_wall_executor.py`.
  - Starts depth and trade streams about 20 seconds before T0.
  - Does not enter before T0.
  - Enters only until `T0 + 250ms`.
  - Sends marketable IOC buy limit when lower wall condition is met.
  - Places/protects stop behind lower wall.
  - Exits when lower wall disappears.
  - In `guard` mode exits on SDK/flow aggressive continuation.
  - Keeps profitable position beyond danger window until exit condition or 15 second timeout.
  - Does not leave position unmanaged on stream/order errors.
- [ ] Run:
  - `python -m pytest tests/test_bybit_wall_executor.py -q`
- [ ] Implement `backend/executor/bybit_wall_executor.py`.
  - Use `wall_strategy.py` for decisions.
  - Use Bybit depth-50 stream and public trades.
  - Use IOC limit for entry:
    - target limit near lower wall or best ask plus `wall_ioc_offset_pct`, whichever is executable and within max stop/funding bounds.
  - Use exchange close helpers for emergency/time exits.
  - Update task status and logs through existing DB/notifier patterns.
  - Emit structured log events for baseline, wall detection, entry, stop updates, SDK state, exit reason.
- [ ] Wire constructor/import in `backend/executor/task_manager.py`.
- [ ] Run:
  - `python -m pytest tests/test_bybit_wall_executor.py tests/test_task_manager_wall_strategy.py -q`
- [ ] Commit checkpoint:
  - `git add backend/executor/bybit_wall_executor.py backend/executor/task_manager.py tests/test_bybit_wall_executor.py`
  - `git commit -m "Implement Bybit wall executor"`

## Task 6: Add WS API Payload Support

- [ ] Write failing test in a new or existing WS handler test.
  - Creating a W task accepts W fields.
  - Invalid `wall_sdk_mode` is rejected or normalized.
  - Defaults are applied when W fields are omitted.
- [ ] Run the focused WS handler test.
- [ ] Implement in `backend/ws/handlers/trading.py`.
  - Parse W config from payload.
  - Validate numeric ranges:
    - `wall_entry_window_ms` between 50 and 1000.
    - `wall_min_bid_multiplier` at least 1.0.
    - `wall_position_timeout_seconds` between 1 and 60.
    - `wall_sdk_mode` in `off`, `log_only`, `guard`.
  - Pass values into `TaskManager.create_task()`.
- [ ] Run:
  - `python -m pytest tests/test_task_manager_wall_strategy.py <ws-handler-test-file> -q`
- [ ] Commit checkpoint:
  - `git add backend/ws/handlers/trading.py <ws-handler-test-file>`
  - `git commit -m "Add wall strategy create task payload"`

## Task 7: Add Frontend W Controls

- [ ] Write failing source-contract tests in `tests/test_frontend_wall_strategy.py`.
  - Strategy W radio exists.
  - W panel exists with controls for:
    - baseline seconds
    - entry window ms
    - bid wall multiplier
    - danger window seconds
    - position timeout seconds
    - SDK mode
  - JS includes W payload fields.
  - Default SDK mode is `log_only`.
- [ ] Run:
  - `python -m pytest tests/test_frontend_wall_strategy.py -q`
- [ ] Implement in `frontend/index.html`.
  - Add W option near A/B/C/D.
  - Add compact W panel.
  - Keep labels short and operational, no long explanatory text.
- [ ] Implement in `frontend/js/trading.js`.
  - Show W panel only for W.
  - Add W defaults.
  - Add W payload in `createAndStartTask()`.
  - Render W task settings in active task/details if the existing UI has such section.
- [ ] Run:
  - `python -m pytest tests/test_frontend_l1_strategy.py tests/test_frontend_api_clients.py tests/test_frontend_wall_strategy.py -q`
- [ ] Commit checkpoint:
  - `git add frontend/index.html frontend/js/trading.js tests/test_frontend_wall_strategy.py`
  - `git commit -m "Add wall strategy UI"`

## Task 8: Integration Verification

- [ ] Run backend tests touched by this work:
  - `python -m pytest tests/test_bybit_market_data.py tests/test_bybit_trading_api.py tests/test_bybit_orderbook_depth50.py tests/test_bybit_wall_detector.py tests/test_adaptive_bridge.py tests/test_bybit_wall_executor.py tests/test_task_manager.py tests/test_task_manager_wall_strategy.py -q`
- [ ] Run frontend source tests:
  - `python -m pytest tests/test_frontend_l1_strategy.py tests/test_frontend_api_clients.py tests/test_frontend_wall_strategy.py -q`
- [ ] Run adaptive SDK tests:
  - `python -m pytest adaptive-sdk/tests -q`
- [ ] Start the app locally if needed:
  - `python backend/main.py`
- [ ] Open UI and verify manually:
  - W option visible.
  - W panel toggles cleanly.
  - Payload sent to `/ws` create task includes W fields.
  - Existing A strategy still creates the same payload as before.
- [ ] Stop the local app process after verification.

## Runtime Logging Requirements

The first live run should log enough to diagnose without replay tooling:

- Baseline samples:
  - timestamp
  - mid
  - bid band range
  - average bid level size
  - number of levels sampled
- Wall detection:
  - lower wall price
  - lower wall size
  - multiplier over baseline
  - upper wall/corridor if present
- Entry:
  - T0 offset in ms
  - best bid/ask
  - IOC limit price
  - filled quantity
  - average fill price
  - stop price
- Management:
  - wall present/missing transitions
  - SDK mode and SDK state
  - flow danger events
  - unrealized PnL percent if available
- Exit:
  - reason
  - exit price
  - hold time ms
  - realized result if available

## Rollback Plan

- W is isolated by strategy enum and task routing.
- Existing A/B/C/D flow must not call W code.
- If W has runtime issues, remove or hide only the W radio in frontend and reject W in `TaskManager`; A/B/C/D remain unaffected.

## Open Decisions For Implementation

- Exact Bybit side mapping for SDK `is_buyer_maker` must be verified against Bybit public trade docs and current observed payloads before enabling `guard` mode as a hard exit.
- Stop implementation depends on existing exchange support. Prefer a real reduce-only stop if supported by current Bybit adapter; otherwise use monitored market/IOC close and log that it is synthetic.
- If current task model becomes too crowded, W config can be moved into a JSON config field later. For this first implementation, explicit fields are simpler and easier to test.
