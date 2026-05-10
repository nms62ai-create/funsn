# L1 Liquidity Catch Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add `L1` as a simplified Binance-only Liquidity Catch strategy with fixed defaults, UI support, Telegram `/task` support, and a 3-second simple management window.

**Architecture:** Add `L1` as a first-class `EntryStrategy` value while reusing `LiquidityCatchExecutor`. Keep full `L` behavior unchanged; branch only where defaults, routing, UI payload, Telegram validation, and post-reconciliation management differ.

**Tech Stack:** Python 3.11+ `aiohttp` backend, vanilla JS frontend, SQLite persistence through existing models, pytest source/unit tests.

---

## File Map

- Modify `backend/storage/models.py`: add `EntryStrategy.LIQUIDITY_CATCH_SIMPLE = "L1"` and expose persisted task strategy/default fields.
- Modify `backend/executor/task_manager.py`: validate Binance-only for both `L` and `L1`, and route both to `LiquidityCatchExecutor`.
- Modify `backend/executor/lc_executor.py`: add simple-profile helpers and an `L1` management branch with TP/SL/3s timeout and no trailing.
- Modify `backend/ws/handlers/trading.py`: apply fixed `L1` defaults for UI-created tasks while preserving full `L` payload behavior.
- Modify `backend/main.py`: update Telegram `/task` parsing/validation for `L1`, including Binance-only and no ninth argument.
- Modify `frontend/index.html`: add `L1` strategy button and mark full-only/simple-visible LC controls with CSS classes.
- Modify `frontend/js/trading.js`: show simplified LC panel for `L1`, build fixed `L1` payload defaults, keep full `L` payload unchanged.
- Modify tests in `tests/`: add focused coverage for backend strategy, Telegram, executor management, and frontend source contracts.

## Task 1: Add Strategy Value and Routing Tests

**Files:**
- Modify: `backend/storage/models.py`
- Modify: `backend/executor/task_manager.py`
- Test: `tests/test_task_manager.py`

- [ ] **Step 1: Write failing tests for `L1` strategy acceptance and routing**

Add tests near existing LC/Binance-only coverage:

```python
def test_create_task_accepts_l1_for_binance():
    async def scenario():
        manager = TaskManager({"binance": FakeExchange(has_credentials=True)}, FakeDatabase())
        task = await manager.create_task(
            exchange="binance",
            symbol="BTCUSDT",
            t0_time=_future_t0(),
            quantity=1.0,
            funding_rate=0.01,
            strategy="L1",
            leverage=5,
        )
        assert task["strategy"] == "L1"
    asyncio.run(scenario())


def test_create_task_rejects_l1_for_non_binance():
    async def scenario():
        manager = TaskManager({"bybit": FakeExchange(has_credentials=True)}, FakeDatabase())
        try:
            await manager.create_task(
                exchange="bybit",
                symbol="BTCUSDT",
                t0_time=_future_t0(),
                quantity=1.0,
                funding_rate=0.01,
                strategy="L1",
                leverage=5,
            )
            raise AssertionError("Expected ValueError")
        except ValueError as exc:
            assert "Liquidity Catch is Binance-only" in str(exc)
    asyncio.run(scenario())
```

- [ ] **Step 2: Run tests and verify failure**

Run:

```bash
python -m pytest tests\test_task_manager.py::test_create_task_accepts_l1_for_binance tests\test_task_manager.py::test_create_task_rejects_l1_for_non_binance -v
```

Expected: fail because `EntryStrategy("L1")` is not defined or validation does not include `L1`.

- [ ] **Step 3: Implement minimal model/routing changes**

In `backend/storage/models.py`, add:

```python
LIQUIDITY_CATCH_SIMPLE = "L1"
```

In `backend/executor/task_manager.py`, replace single-strategy LC checks with membership:

```python
LIQUIDITY_CATCH_STRATEGIES = {
    EntryStrategy.LIQUIDITY_CATCH,
    EntryStrategy.LIQUIDITY_CATCH_SIMPLE,
}
```

Use the set for:

```python
if EntryStrategy(strategy) in LIQUIDITY_CATCH_STRATEGIES and str(exchange).lower() != "binance":
    raise ValueError("Liquidity Catch is Binance-only")
```

and route `task.strategy in LIQUIDITY_CATCH_STRATEGIES` to `LiquidityCatchExecutor`.

- [ ] **Step 4: Run strategy/routing tests**

Run:

```bash
python -m pytest tests\test_task_manager.py -v
```

Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add backend/storage/models.py backend/executor/task_manager.py tests/test_task_manager.py
git commit -m "feat: add L1 strategy routing"
```

## Task 2: Add L1 Defaults in WS Task Creation

**Files:**
- Modify: `backend/ws/handlers/trading.py`
- Test: `tests/test_main_bybit_integration.py` or create `tests/test_ws_trading_l1.py`

- [ ] **Step 1: Write failing handler test**

Add a test that calls `main.handle_ws_message` with `strategy: "L1"` and asserts fixed defaults:

```python
def test_create_task_applies_l1_defaults(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()
        ws = _FakeWs()
        await main.handle_ws_message(
            ws,
            json.dumps({
                "type": "create_task",
                "data": {
                    "exchange": "binance",
                    "symbol": "BTCUSDT",
                    "t0_time": "23:59:59",
                    "quantity": 100.0,
                    "quantity_mode": "usdt",
                    "funding_rate": 0.008,
                    "strategy": "L1",
                    "leverage": 10,
                    "lc_blackout_s": 9.0,
                    "lc_zone_width_pct": 0.1,
                },
            }),
        )
        kwargs = main.task_manager.create_calls[-1]
        assert kwargs["strategy"] == "L1"
        assert kwargs["lc_ladder_count"] == 3
        assert kwargs["lc_ladder_weights"] == [0.2, 0.3, 0.5]
        assert kwargs["lc_placement_offset_ms"] == 100
        assert kwargs["lc_stop_loss_pct"] == 0.01
        assert kwargs["lc_take_profit_factor"] == 0.8
        assert kwargs["lc_zone_width_pct"] == 0.8
        assert kwargs["lc_blackout_s"] == 1.0
        assert kwargs["lc_history_source"] == "all"
        assert kwargs["lc_management_timeout_s"] == 3.0
    asyncio.run(scenario())
```

- [ ] **Step 2: Run test and verify failure**

Run:

```bash
python -m pytest tests\test_main_bybit_integration.py::test_create_task_applies_l1_defaults -v
```

Expected: fail because handler currently passes client LC values or lacks management timeout.

- [ ] **Step 3: Implement L1 default payload helper**

In `backend/ws/handlers/trading.py`, add a local helper:

```python
def _apply_l1_defaults(data: dict) -> dict:
    merged = dict(data)
    merged.update({
        "lc_ladder_count": 3,
        "lc_ladder_weights": [0.2, 0.3, 0.5],
        "lc_placement_offset_ms": int(data.get("lc_placement_offset_ms", 100) or 100),
        "lc_stop_loss_pct": 0.01,
        "lc_take_profit_factor": 0.8,
        "lc_profit_activation": 0.0,
        "lc_profit_lock": 0.0,
        "lc_zone_width_pct": 0.8,
        "lc_blackout_s": 1.0,
        "lc_history_source": "all",
        "lc_management_timeout_s": 3.0,
    })
    return merged
```

Before calling `ctx.task_manager.create_task`, if `strategy == "L1"`, replace `data` with the merged defaults. Preserve `lc_test_mode` and `lc_test_drop_multiple` from UI.

Pass `lc_management_timeout_s` through `create_task`.

- [ ] **Step 4: Run handler tests**

Run:

```bash
python -m pytest tests\test_main_bybit_integration.py tests\test_ws_router.py -v
```

Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add backend/ws/handlers/trading.py tests/test_main_bybit_integration.py
git commit -m "feat: apply L1 defaults in WS task creation"
```

## Task 3: Implement L1 Simple Management

**Files:**
- Modify: `backend/executor/lc_executor.py`
- Test: `tests/test_lc_executor.py`

- [ ] **Step 1: Write failing executor tests**

Add tests:

```python
def test_l1_management_closes_after_three_second_window_without_trailing(monkeypatch):
    async def scenario():
        exchange = _FakeLcExchange(mark_price_sequence=[100.1, 100.1, 100.1])
        exchange.exposure = {"position_qty": 0.6, "entry_price": 100.0}
        task = _make_task(strategy=EntryStrategy.LIQUIDITY_CATCH_SIMPLE, lc_management_timeout_s=3.0)
        executor = LiquidityCatchExecutor(task=task, exchange=exchange, db=object())
        executor._analysis_result = {"median_drop_multiple": 0.8, "median_rebound_ratio": 0.5}
        executor._trade_record = TradeRecord(
            exchange=task.exchange,
            symbol=task.symbol,
            side="BUY",
            quantity=task.quantity,
            funding_rate=task.funding_rate,
            strategy=task.strategy.value,
            leverage=task.leverage,
            status=TradeStatus.FAILED.value,
            t0_time=task.t0_time.isoformat(),
        )
        executor._shadow_position_qty = 0.6
        executor._exchange_now_ms = _controlled_now_advancing_past_timeout
        await executor._run_phase_6_management()
        assert exchange.market_close_calls == [{"symbol": "BTCUSDT", "side": "SELL", "quantity": 0.6}]
        assert executor._trade_record.status == TradeStatus.SUCCESS.value
    asyncio.run(scenario())
```

Use an existing test style and monkeypatch `time.time` or set `lc_management_timeout_s=0.01` to keep the test fast. Also add a test where price reaches TP and closes immediately.

- [ ] **Step 2: Run tests and verify failure**

Run:

```bash
python -m pytest tests\test_lc_executor.py::test_l1_management_closes_after_three_second_window_without_trailing -v
```

Expected: fail because `L1` strategy and simple management do not exist yet.

- [ ] **Step 3: Implement profile helpers and management branch**

In `backend/executor/lc_executor.py`, add:

```python
def _is_l1(self) -> bool:
    return getattr(self._task.strategy, "value", self._task.strategy) == "L1"
```

At the top of `_run_phase_6_management`, after resolving entry and goals, branch:

```python
if self._is_l1():
    await self._run_l1_management_loop(managed_qty, entry_price)
    return
```

Implement `_run_l1_management_loop` using existing TP/SL formula, no `activation_price`, no `lock_price`, no `protection_active`. Loop until timeout:

```python
timeout_s = float(getattr(self._task, "lc_management_timeout_s", 3.0) or 3.0)
started = time.time()
while not self._cancelled:
    if time.time() - started > timeout_s:
        break
    mark = await self._exchange.get_mark_price(self._task.symbol)
    if mark and (mark >= tp_price or mark <= sl_price):
        break
    await asyncio.sleep(0.2)
await self._exchange.market_close(self._task.symbol, "SELL", managed_qty)
self._set_state(TaskState.DONE)
self._trade_record.status = TradeStatus.SUCCESS.value
```

Set `close_price` when a mark triggered TP/SL or when a final mark is available.

- [ ] **Step 4: Run LC executor tests**

Run:

```bash
python -m pytest tests\test_lc_executor.py tests\test_lc_analyzer.py tests\test_lc_heatmap.py -v
```

Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add backend/executor/lc_executor.py tests/test_lc_executor.py
git commit -m "feat: add L1 simple liquidity catch management"
```

## Task 4: Add Telegram L1 Support

**Files:**
- Modify: `backend/main.py`
- Test: `tests/test_main_bybit_integration.py` or create `tests/test_telegram_l1_task.py`

- [ ] **Step 1: Write failing Telegram tests**

Add tests:

```python
def test_telegram_task_creates_l1_with_defaults(monkeypatch):
    async def scenario():
        _reset_main_state()
        main.task_manager = _FakeCreateTaskManager()
        main.notifier = _FakeTelegramNotifier()
        main.exchanges = {"binance": _FakeBybitTradingExchange()}
        await main.on_tg_task_command("chat-1", "/task binance BTCUSDT 23:59 100 0.8 L1 10")
        task = main.task_manager.added_tasks[0]
        assert task.strategy.value == "L1"
        assert task.funding_rate == 0.008
        assert task.lc_ladder_count == 3
        assert task.lc_ladder_weights == [0.2, 0.3, 0.5]
        assert task.lc_stop_loss_pct == 0.01
        assert task.lc_take_profit_factor == 0.8
        assert task.lc_zone_width_pct == 0.8
        assert task.lc_blackout_s == 1.0
        assert task.lc_history_source == "all"
        assert task.lc_management_timeout_s == 3.0
        assert task.lc_test_mode is False
    asyncio.run(scenario())


def test_telegram_task_rejects_l1_non_binance(monkeypatch):
    ...


def test_telegram_task_rejects_l1_extra_argument(monkeypatch):
    ...
```

- [ ] **Step 2: Run tests and verify failure**

Run:

```bash
python -m pytest tests\test_main_bybit_integration.py::test_telegram_task_creates_l1_with_defaults -v
```

Expected: fail because `L1` is unknown or defaults are missing.

- [ ] **Step 3: Implement Telegram validation/defaults**

In `backend/main.py:on_tg_task_command`:

- parse `strategy_char = parts[6].upper()`
- if `strategy_char == "L1"`:
  - require `ex_name == "binance"`
  - require `len(parts) == 8`
  - set fixed LC defaults on the `TradeTask`
  - set `ff_pct=0.0`
- for other strategies keep existing optional `FF_%` parsing.

Set attributes after `TradeTask(...)` creation:

```python
if strategy_char == "L1":
    task.lc_ladder_count = 3
    task.lc_ladder_weights = [0.2, 0.3, 0.5]
    task.lc_placement_offset_ms = 100
    task.lc_stop_loss_pct = 0.01
    task.lc_take_profit_factor = 0.8
    task.lc_profit_activation = 0.0
    task.lc_profit_lock = 0.0
    task.lc_zone_width_pct = 0.8
    task.lc_blackout_s = 1.0
    task.lc_history_source = "all"
    task.lc_management_timeout_s = 3.0
    task.lc_test_mode = False
```

- [ ] **Step 4: Run Telegram/main tests**

Run:

```bash
python -m pytest tests\test_main_bybit_integration.py tests\test_telegram_notifier.py tests\test_main_settings_security.py -v
```

Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add backend/main.py tests/test_main_bybit_integration.py
git commit -m "feat: support L1 Telegram tasks"
```

## Task 5: Add Frontend L1 UI and Payload

**Files:**
- Modify: `frontend/index.html`
- Modify: `frontend/js/trading.js`
- Test: `tests/test_frontend_api_clients.py` or create `tests/test_frontend_l1_strategy.py`

- [ ] **Step 1: Write failing frontend source tests**

Add source-contract tests:

```python
def test_frontend_exposes_l1_strategy_button():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")
    assert 'value="L1"' in html
    assert "stratL1" in html


def test_frontend_l1_payload_uses_fixed_defaults():
    js = (ROOT / "frontend" / "js" / "trading.js").read_text(encoding="utf-8")
    assert "strategy === 'L1'" in js
    assert "lc_blackout_s: 1.0" in js
    assert "lc_zone_width_pct: 0.8" in js
    assert "lc_ladder_weights: [0.2, 0.3, 0.5]" in js
    assert "lc_management_timeout_s: 3.0" in js
```

- [ ] **Step 2: Run tests and verify failure**

Run:

```bash
python -m pytest tests\test_frontend_l1_strategy.py -v
```

Expected: fail because UI and JS do not contain `L1`.

- [ ] **Step 3: Update HTML**

In `frontend/index.html`, add strategy option:

```html
<div class="strategy-option strategy-option-lc">
    <input type="radio" name="strategy" value="L1" id="stratL1">
    <label for="stratL1">
        <span class="strategy-letter strategy-letter-lc">L1</span>
        <span class="strategy-desc">Ловля пролива Lite</span>
    </label>
</div>
```

Add marker classes to controls:

- full-only: ladder count, weights, SL, TP factor, profit activation, profit lock, zone width, blackout, history source
- simple-visible: test mode, test drop multiple, placement offset, analysis block

- [ ] **Step 4: Update JS panel/payload behavior**

In `frontend/js/trading.js`:

- show LC panel for `strategy === 'L' || strategy === 'L1'`
- toggle a class such as `lcPanel.classList.toggle('simple', selected === 'L1')`
- add `_getL1Payload()`:

```javascript
_getL1Payload() {
    return {
        lc_ladder_count: 3,
        lc_ladder_weights: [0.2, 0.3, 0.5],
        lc_placement_offset_ms: Math.max(0, parseInt(document.getElementById('lcPlacementOffsetMs')?.value || '100', 10) || 100),
        lc_stop_loss_pct: 0.01,
        lc_take_profit_factor: 0.8,
        lc_profit_activation: 0.0,
        lc_profit_lock: 0.0,
        lc_zone_width_pct: 0.8,
        lc_blackout_s: 1.0,
        lc_test_mode: document.getElementById('lcTestMode')?.checked || false,
        lc_test_drop_multiple: parseFloat(document.getElementById('lcTestDropMultiple')?.value || '1'),
        lc_history_source: 'all',
        lc_management_timeout_s: 3.0,
    };
}
```

Call `_getLCPayload()` for `L`, `_getL1Payload()` for `L1`.

If no existing CSS supports hiding marker classes, add minimal rules in existing stylesheet after inspecting `frontend/css/style.css`.

- [ ] **Step 5: Run frontend tests**

Run:

```bash
python -m pytest tests\test_frontend_l1_strategy.py tests\test_frontend_api_clients.py tests\test_frontend_bybit_support.py -v
```

Expected: all pass.

- [ ] **Step 6: Commit**

```bash
git add frontend/index.html frontend/js/trading.js frontend/css/style.css tests/test_frontend_l1_strategy.py
git commit -m "feat: add L1 frontend controls"
```

## Task 6: Integration Verification

**Files:**
- No new files unless fixing failures.

- [ ] **Step 1: Run focused backend strategy suite**

Run:

```bash
python -m pytest tests\test_task_manager.py tests\test_lc_executor.py tests\test_lc_analyzer.py tests\test_lc_heatmap.py tests\test_order_strategies.py -v
```

Expected: all pass.

- [ ] **Step 2: Run Telegram/settings suite**

Run:

```bash
python -m pytest tests\test_main_bybit_integration.py tests\test_telegram_notifier.py tests\test_main_settings_security.py -v
```

Expected: all pass.

- [ ] **Step 3: Run frontend/source contracts**

Run:

```bash
python -m pytest tests\test_frontend_l1_strategy.py tests\test_frontend_api_clients.py tests\test_frontend_bybit_support.py -v
```

Expected: all pass.

- [ ] **Step 4: Run full test suite if time permits**

Run:

```bash
python -m pytest
```

Expected: all pass. If external-network-sensitive tests fail, capture exact failures and rerun the focused local suites.

- [ ] **Step 5: Commit final verification fixes if any**

```bash
git add <changed-files>
git commit -m "test: verify L1 liquidity catch integration"
```

## Notes and Risks

- The repository was initialized locally after the project already existed, so many source files may still be untracked. Do not accidentally commit runtime databases, logs, keys, or cache files.
- Keep `L` behavior unchanged. Any `L` test failure should be treated as a regression.
- Do not add Telegram test mode for `L1` in this change.
- Do not make `L1` available on Bybit or other exchanges.
- Do not reinterpret the funding input: `0.8` must mean `0.8%`, stored as `0.008`.
