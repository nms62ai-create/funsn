# T0 Clock Safety Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make `TradeExecutor` biased against early entry before exchange-side `T0` while reducing excessive `NO_TRADE` outcomes from the current strict clock-quality gate.

**Architecture:** Keep the existing final pre-`T0` clock sync flow, but split timing into two views: a diagnostic median offset and a conservative safe offset used by the final wait path. Implement the timing semantics first, then relax thresholds and update tests around the new behavior.

**Tech Stack:** Python 3.13, `asyncio`, `pytest`

---

## File Structure

### Backend files to modify

- `backend/config.py`
  Add explicit config for anti-early-entry safety margin and adjust default `T0` thresholds after the wait path becomes conservative.
- `backend/executor/trade_executor.py`
  Compute and store `safe_offset_ms`, use it in the final pre-`T0` wait path, separate hard gate from softer warning-level timing degradation, and extend timing logs.

### Test files to modify

- `tests/test_trade_executor_latency.py`
  Extend fake exchanges and add regression coverage for conservative safe-offset computation, reduced false `NO_TRADE`, and continued blocking for clearly bad sync quality.

## Implementation Notes

- Do not start by raising thresholds only. That would reduce `NO_TRADE` but reintroduce the original early-entry funding bug.
- Preserve the existing `sync_time()` sampling loop and diagnostics wiring. The main semantic change is which offset is used by `_wait_until(t0)`.
- Keep current log names where reasonable, but add explicit safe-timing fields so production logs can be tuned later.
- Favor TDD: add failing tests for safe-offset behavior before changing executor logic.

## Commands Reference

- Focused T0 latency suite:
  - `pytest tests/test_trade_executor_latency.py -v`
- Wider trade executor regression sweep:
  - `pytest tests/test_trade_executor_latency.py tests/test_trade_executor_post_t0_safety.py tests/test_trade_executor_buy_timeout_recovery.py tests/test_trade_executor_sell_timeout_recovery.py tests/test_trade_executor_market_close_fail.py tests/test_trade_executor_orderbook_countdown_retry.py -v`
- Broader funding/trading regression sweep:
  - `pytest tests/test_task_manager.py tests/test_trade_executor_latency.py tests/test_trade_executor_post_t0_safety.py -v`

### Task 1: Lock In Safe-Offset Expectations with Failing Tests

**Files:**
- Modify: `tests/test_trade_executor_latency.py`
- Test: `tests/test_trade_executor_latency.py`

- [ ] **Step 1: Add a failing test for conservative safe offset computation**

```python
def test_trade_executor_uses_conservative_safe_offset_from_clock_samples():
    exchange = _ClockQualityGateExchange([
        (20, 40),
        (18, 60),
        (35, 120),
        (22, 50),
        (19, 55),
    ])
    executor = TradeExecutor(task=_build_task(), exchange=exchange)

    quality = await executor._run_clock_sync_samples(max_samples=5, spacing_ms=0)

    assert quality["offset_ms"] == 20
    assert quality["safe_offset_ms"] < quality["offset_ms"]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_trade_executor_latency.py::test_trade_executor_uses_conservative_safe_offset_from_clock_samples -v`
Expected: FAIL because `safe_offset_ms` does not exist yet

- [ ] **Step 3: Add a failing test proving moderate jitter no longer forces `NO_TRADE`**

```python
def test_trade_executor_allows_moderate_clock_jitter_when_safe_offset_is_usable(monkeypatch):
    monkeypatch.setattr("executor.trade_executor.WARMUP_SECONDS", 0.0)
    exchange = _ClockQualityGateExchange([
        (15, 90),
        (18, 110),
        (12, 140),
        (20, 95),
        (17, 105),
    ])
    executor = TradeExecutor(task=_near_future_task(), exchange=exchange)

    record = await executor.execute()

    assert record.status == "SUCCESS"
```

- [ ] **Step 4: Run test to verify it fails**

Run: `pytest tests/test_trade_executor_latency.py::test_trade_executor_allows_moderate_clock_jitter_when_safe_offset_is_usable -v`
Expected: FAIL because current thresholds/gate still return `NO_TRADE`

- [ ] **Step 5: Add a failing test that clearly bad sync still rejects**

```python
def test_trade_executor_still_rejects_extreme_clock_instability(monkeypatch):
    monkeypatch.setattr("executor.trade_executor.WARMUP_SECONDS", 0.0)
    exchange = _ClockQualityGateExchange([
        (10, 220),
        (90, 320),
        (-110, 280),
        (140, 350),
        (-130, 300),
    ])
    executor = TradeExecutor(task=_near_future_task(), exchange=exchange)

    record = await executor.execute()

    assert record.status == "NO_TRADE"
```

- [ ] **Step 6: Run focused latency suite**

Run: `pytest tests/test_trade_executor_latency.py -v`
Expected: existing tests pass, new safe-offset/jitter tests fail

### Task 2: Implement Safe Offset and Conservative Final Wait

**Files:**
- Modify: `backend/executor/trade_executor.py`
- Modify: `backend/config.py`
- Test: `tests/test_trade_executor_latency.py`

- [ ] **Step 1: Add explicit config values for safe timing**

In `backend/config.py`, add:

```python
T0_EARLY_ENTRY_SAFETY_MARGIN_MS = int(os.getenv("T0_EARLY_ENTRY_SAFETY_MARGIN_MS", "25"))
```

Do not tune the hard thresholds in this step yet unless required for compilation.

- [ ] **Step 2: Add executor fields for safe timing**

In `TradeExecutor.__init__`, add fields such as:

```python
self._safe_clock_offset_ms: int = 0
self._clock_samples: list[dict[str, int]] = []
```

- [ ] **Step 3: Update `_run_clock_sync_samples()` to compute safe offset**

Implement:

```python
offset_lower_bound_ms = offset_ms - int(sync_rtt_ms / 2) - T0_EARLY_ENTRY_SAFETY_MARGIN_MS
safe_offset_ms = min(lower_bounds) if lower_bounds else median_offset
```

Return and store:

```python
"median_offset_ms": median_offset,
"safe_offset_ms": safe_offset_ms,
"early_entry_safety_margin_ms": T0_EARLY_ENTRY_SAFETY_MARGIN_MS,
```

Keep `offset_ms` for backward compatibility, but set it intentionally:

- either keep `offset_ms` as median for diagnostics;
- or introduce explicit `median_offset_ms` and avoid ambiguity in logs.

- [ ] **Step 4: Use safe offset in the final pre-`T0` wait path**

Do not globally replace all exchange-time calculations at once.
Add a dedicated final wait path or parameter so that the pre-`T0` wait uses:

```python
exchange_now = local_now + self._safe_clock_offset_ms
```

while preserving existing logging and non-`T0` timing helpers where possible.

- [ ] **Step 5: Extend `T0_CLOCK_SYNC` logging**

Add fields:

```python
median_offset_ms
safe_offset_ms
early_entry_safety_margin_ms
```

- [ ] **Step 6: Run focused tests**

Run: `pytest tests/test_trade_executor_latency.py::test_trade_executor_uses_conservative_safe_offset_from_clock_samples -v`
Expected: PASS

- [ ] **Step 7: Run the whole latency suite**

Run: `pytest tests/test_trade_executor_latency.py -v`
Expected: safe-offset computation tests pass; moderate-jitter test may still fail until gate tuning lands

### Task 3: Relax the Gate Only After Safe Timing Is Live

**Files:**
- Modify: `backend/config.py`
- Modify: `backend/executor/trade_executor.py`
- Modify: `tests/test_trade_executor_latency.py`
- Test: `tests/test_trade_executor_latency.py`

- [ ] **Step 1: Update default thresholds**

In `backend/config.py`, change defaults to:

```python
T0_MAX_SYNC_RTT_MS = int(os.getenv("T0_MAX_SYNC_RTT_MS", "250"))
T0_MAX_CLOCK_UNCERTAINTY_MS = int(os.getenv("T0_MAX_CLOCK_UNCERTAINTY_MS", "80"))
```

- [ ] **Step 2: Keep hard-fail semantics only for clearly unsafe states**

Adjust `_clock_quality_gate()` so it still rejects:

- fewer than 3 valid samples
- very bad RTT / uncertainty over the new thresholds

Do not add complex scoring logic unless needed. YAGNI.

- [ ] **Step 3: Add warning-level degraded timing log when appropriate**

If the final sync is usable but noisy, emit a warning log such as:

```python
"CLOCK_QUALITY_WARN: degraded timing ..."
```

without returning `NO_TRADE`.

- [ ] **Step 4: Run the moderate-jitter test**

Run: `pytest tests/test_trade_executor_latency.py::test_trade_executor_allows_moderate_clock_jitter_when_safe_offset_is_usable -v`
Expected: PASS

- [ ] **Step 5: Run the extreme-instability rejection test**

Run: `pytest tests/test_trade_executor_latency.py::test_trade_executor_still_rejects_extreme_clock_instability -v`
Expected: PASS

- [ ] **Step 6: Re-run the existing unreliable-sync regression**

Run: `pytest tests/test_trade_executor_latency.py::test_trade_executor_skips_trade_when_final_clock_sync_is_unreliable -v`
Expected: PASS or update the fixture samples if they now represent only moderate jitter instead of extreme instability

### Task 4: Verify Early-Entry Safety Signals and Full Regressions

**Files:**
- Modify: `tests/test_trade_executor_latency.py`
- Test: `tests/test_trade_executor_latency.py`
- Test: `tests/test_trade_executor_post_t0_safety.py`
- Test: `tests/test_trade_executor_buy_timeout_recovery.py`
- Test: `tests/test_trade_executor_sell_timeout_recovery.py`
- Test: `tests/test_trade_executor_market_close_fail.py`
- Test: `tests/test_trade_executor_orderbook_countdown_retry.py`
- Test: `tests/test_task_manager.py`

- [ ] **Step 1: Add a log-shape regression test for safe timing fields**

```python
def test_t0_clock_sync_log_includes_safe_timing_fields():
    ...
    assert "safe_offset_ms=" in rendered_log
    assert "median_offset_ms=" in rendered_log
    assert "early_entry_safety_margin_ms=" in rendered_log
```

- [ ] **Step 2: Run the focused latency suite**

Run: `pytest tests/test_trade_executor_latency.py -v`
Expected: PASS

- [ ] **Step 3: Run wider trade executor regressions**

Run: `pytest tests/test_trade_executor_latency.py tests/test_trade_executor_post_t0_safety.py tests/test_trade_executor_buy_timeout_recovery.py tests/test_trade_executor_sell_timeout_recovery.py tests/test_trade_executor_market_close_fail.py tests/test_trade_executor_orderbook_countdown_retry.py -v`
Expected: PASS

- [ ] **Step 4: Run broader trading regressions**

Run: `pytest tests/test_task_manager.py tests/test_trade_executor_latency.py tests/test_trade_executor_post_t0_safety.py -v`
Expected: PASS

- [ ] **Step 5: Document tuning outcomes in log review notes**

Capture from fresh logs:

- whether `safe_offset_ms` is consistently below `median_offset_ms`
- how often `CLOCK_QUALITY_WARN` appears
- whether `NO_TRADE` frequency is lower than before without reintroducing pre-`T0` submissions

## Stop Conditions

Stop and reassess if:

- safe timing cannot be implemented without breaking non-`T0` timing semantics elsewhere in `TradeExecutor`
- relaxed thresholds allow tests or real logs to show likely early-entry bias again
- the existing unreliable-sync regression no longer represents the intended hard-fail case and needs a clearer fixture model

## Completion Criteria

The implementation is complete when:

- `TradeExecutor` computes and stores a conservative `safe_offset_ms`
- final pre-`T0` wait uses that safe offset
- moderate `Bybit` jitter no longer causes excessive `NO_TRADE`
- clearly bad sync still blocks trading
- logs expose both diagnostic and safety timing fields
- focused and wider trade executor regression suites pass
