# Modular Monolith Refactor Design

## Summary

The current repository is still workable, but adding new features safely is getting more expensive because the main extension points are overloaded:

- `backend/main.py` mixes startup, dependency wiring, `WS` transport, request routing, and parts of domain orchestration;
- frontend tab modules, especially the spread stack, combine transport, state, domain semantics, chart orchestration, and DOM updates;
- `WS` payload shapes are implicit in many places instead of being treated as stable contracts.

The goal of this refactor is not to rewrite the application into microservices or a plugin platform. The goal is to keep the current monolith, but make it modular enough that new features can be added without repeatedly touching the same large files and without breaking existing behavior.

The recommended direction is a contract-first modular monolith:

- keep one backend process and one frontend app;
- move `WS` handling into domain-specific handlers;
- introduce an explicit application context instead of relying on module-level globals;
- isolate frontend transport from domain clients and tab controllers;
- make contracts and domain boundaries the default extension path.

## Goals

- Reduce the chance that a new feature requires edits across multiple high-risk files.
- Make `WS`/UI/backend changes follow predictable paths.
- Preserve current domain separation between `Funding`, `Liquidity Catch`, and `Spread Scanner`.
- Make backward compatibility visible through explicit transport contracts and tests.
- Keep the refactor limited to one or two iterations, not a full rewrite.

## Non-Goals

- No migration to microservices.
- No event bus or generic plugin framework in this phase.
- No replacement of the current `aiohttp` + WebSocket architecture.
- No redesign of trading math or spread semantics as part of the structural refactor itself.
- No broad cleanup unrelated to feature velocity or regression risk.

## Problems to Solve

### 1. `main.py` Is Overloaded

`backend/main.py` currently acts as:

- composition root;
- runtime bootstrap;
- `WS` endpoint;
- `WS` message router;
- reply serializer;
- holder of global application state;
- partial orchestration layer.

This makes every new `WS` feature or behavioral tweak more expensive and increases regression risk.

### 2. Frontend Domain Logic Is Too Concentrated

Large frontend files, especially in the spread area, currently combine:

- transport calls;
- state storage;
- domain-mode semantics;
- chart coordination;
- DOM updates.

That makes even small changes risky because behavior and rendering concerns are tightly coupled.

### 3. Contracts Are Implicit

The backend and frontend share many `WS` message shapes, but those shapes are mostly defined by convention. When contracts are implicit:

- payloads drift more easily;
- naming inconsistencies accumulate;
- refactors break behavior silently;
- tests become less targeted.

### 4. Global State Makes Refactoring Harder

Module-level globals in the backend make it harder to:

- understand dependencies;
- isolate handlers for testing;
- move code safely without changing behavior.

## Recommended Architecture

### Backend Structure

Target structure:

- `backend/main.py`
- `backend/app_context.py`
- `backend/ws/router.py`
- `backend/ws/handlers/`
- `backend/ws/contracts/`

Responsibilities:

- `main.py`
  - create the app;
  - build dependencies;
  - register routes;
  - own startup and shutdown only.

- `app_context.py`
  - store explicitly wired runtime dependencies such as:
    - `db`
    - `auth`
    - `funding_monitor`
    - `task_manager`
    - `spread_monitor`
    - `spread_chart_service`
    - `spread_live_bridge`
    - `notifier`
    - `exchanges`

- `ws/router.py`
  - map `message_type` to a handler;
  - normalize request dispatch;
  - centralize reply/error framing.

- `ws/handlers/*.py`
  - one thin module per domain:
    - `funding.py`
    - `trading.py`
    - `spread.py`
    - `settings.py`
    - `history.py`
    - optional `system.py`
  - validate inputs;
  - call domain services;
  - return payloads shaped by contracts;
  - avoid business logic.

- `ws/contracts/`
  - provide serialization helpers and canonical payload builders;
  - keep wire format stable and visible.

### Frontend Structure

Target structure:

- `frontend/js/ws.js`
- `frontend/js/api/`
- `frontend/js/tabs/`
- `frontend/js/spread/`

Responsibilities:

- `ws.js`
  - connect;
  - reconnect;
  - authenticate;
  - maintain request/response correlation;
  - expose a transport-only API.

- `api/*.js`
  - one domain client per backend contract family;
  - hide raw `WS.send(...)` details from tabs.

- `tabs/*.js`
  - act as page-level controllers;
  - coordinate user interactions and view updates;
  - avoid direct knowledge of transport framing.

- `spread/*.js`
  - isolate spread-specific complexity into focused modules such as:
    - state
    - loading/data coordination
    - live update orchestration
    - chart controller
    - view helpers

## Architectural Rules

The refactor should establish and enforce these rules:

### Rule 1. Composition Root Only

`backend/main.py` must not accumulate new trading or spread logic.

### Rule 2. Handlers Are Thin

`WS` handlers may:

- parse input;
- call services;
- shape responses.

They must not:

- implement domain math;
- contain exchange logic;
- perform repository-heavy orchestration inline.

### Rule 3. Contracts Are First-Class

Every commonly used `WS` message must have one obvious payload definition path.

### Rule 4. Domain Boundaries Stay Intact

The refactor must preserve the current intended separation between:

- funding monitoring;
- timed execution around `T0`;
- `Liquidity Catch`;
- spread scanning;
- spread live `WS`.

### Rule 5. Frontend Tabs Consume Domain Clients, Not Raw Wire Shapes

A tab controller should not need to know low-level transport details unless it is specifically part of transport behavior.

## Extension Model After Refactor

New functionality should follow predictable paths:

### New Backend Feature

Path:

`contract -> handler -> service/executor/repository -> tests`

Expected outcome:

- one domain handler entrypoint;
- minimal or no edits to `main.py`;
- minimal wire-shape duplication.

### New Trading Strategy

Path:

- register strategy at the task/executor boundary;
- implement strategy-specific service or executor logic;
- expose only necessary controls through contracts and handlers.

Expected outcome:

- strategy behavior changes stay inside strategy-oriented modules;
- no spread/funding cross-contamination.

### New Exchange or Provider

Path:

- implement adapter/provider contract;
- wire it in startup/context;
- expose capabilities through existing domain services.

Expected outcome:

- exchange-specific behavior does not leak into unrelated UI code.

### New UI Flow or Tab

Path:

`api client -> tab controller -> view helpers/components`

Expected outcome:

- transport remains reusable;
- state and rendering stay local to the feature.

## Iteration Plan

### Iteration 1: Stabilize Entry Points

Primary objective:

Move the application from overloaded shared files to explicit extension seams without changing core product behavior.

Scope:

- introduce `app_context`;
- extract `WS` router from `backend/main.py`;
- split `WS` handling into domain-specific handler modules;
- introduce backend contract helpers for the most common request/response families;
- introduce frontend domain API clients;
- reduce raw transport usage inside tab modules.

Priority contracts for the first pass:

- `get_funding`
- `create_task`
- `get_active_tasks`
- `get_spread_overview`
- `get_spread_chart`
- `connect_spread_ws`

Success criteria:

- `main.py` is reduced to composition and lifecycle responsibilities;
- adding one `WS` action no longer requires editing a large `match` block in `main.py`;
- tabs call domain clients instead of hand-building transport requests everywhere.

### Iteration 2: Decompose High-Risk Feature Modules

Primary objective:

Reduce change surface in the most failure-prone feature areas, especially spread frontend logic.

Scope:

- split `frontend/js/spread-scanner.js` into focused spread modules;
- separate state, data loading, live update handling, chart orchestration, and view updates;
- replace backend global access patterns with app-context-driven access where still needed;
- add targeted compatibility tests for `WS` contracts and spread-mode invariants.

Success criteria:

- spread live mode and scan mode semantics remain explicit and testable;
- chart behavior changes do not require editing unrelated loading logic;
- contract regressions are caught closer to the transport boundary.

## Testing Strategy

Testing should focus on regression resistance, not just line coverage.

### Backend

- add focused tests for `WS` handlers and reply payloads;
- test contract shaping independently from the full server startup path where possible;
- keep domain-service tests separate from handler tests.

### Frontend

- add source-contract tests around API client usage and key spread mode boundaries;
- preserve current tests that catch string or message regressions;
- add targeted tests for:
  - live `WS` connection semantics;
  - `Raw Spread` vs `Tradeable Spread` display behavior;
  - selected-symbol-only live flow assumptions.

## Risks

### Risk 1. Structural Refactor Bleeds into Behavior Change

Mitigation:

- keep iteration 1 behavior-preserving;
- avoid changing trading or spread formulas during the structural pass.

### Risk 2. Contract Migration Causes UI/Backend Drift

Mitigation:

- move one contract family at a time;
- add tests at the contract boundary during extraction.

### Risk 3. Refactor Stops Midway and Leaves Two Patterns

Mitigation:

- complete each extraction end-to-end per domain slice;
- avoid introducing new features into half-migrated paths.

## Decision

Proceed with a medium-scope, contract-first modular monolith refactor in two iterations:

1. stabilize backend and frontend entry points;
2. decompose the largest high-risk feature modules and add boundary tests.

This is the smallest refactor likely to materially improve feature velocity without taking on the cost and risk of a full architectural rewrite.
