# T0 Clock Safety Design

## Summary

The current `T0` clock-quality gate in `TradeExecutor` is trying to solve the right problem, but with the wrong control point.

The real production failure is not simply "clock sync is noisy". The real failure is:

- local code decides that exchange time has already reached `T0`;
- order submission starts;
- exchange-side execution timestamp lands before the configured funding boundary;
- the trade receives the wrong funding outcome.

This means the highest-priority requirement is:

- never bias the timing model toward early entry before `T0`.

The current implementation uses sampled clock sync results to compute `median_offset`, then uses that offset directly in `_wait_until(t0)`.

That is dangerous because:

- `median_offset` is an estimate optimized for central tendency;
- but `T0` gating is a safety problem, not an estimation problem;
- a slightly optimistic offset can still cause an early submit even when the quality gate passes.

The recommended direction is:

1. keep multi-sample clock sync;
2. introduce a conservative `safe_offset_ms` for waiting logic;
3. continue to use diagnostics and a gate, but relax them after the timing path becomes anti-early-entry by design.

## Goals

- Prevent order submission before exchange-side `T0`.
- Reduce false `NO_TRADE` outcomes caused by overly strict current thresholds.
- Preserve the existing warmup and `T0` execution structure.
- Make clock-safety behavior explicit and testable.

## Non-Goals

- No removal of final pre-`T0` clock sampling.
- No redesign of order placement logic or strategy math.
- No exchange-wide timing subsystem rewrite beyond `TradeExecutor` timing behavior.
- No attempt to perfectly estimate true one-way latency.

## Current Behavior

The current flow in `TradeExecutor` is:

1. run final clock sync samples shortly before `T0`;
2. compute:
   - `median_offset`
   - `median_rtt`
   - `best_rtt`
   - `worst_rtt`
   - `clock_uncertainty_ms`
3. store `median_offset` into `_clock_offset_ms`;
4. run `_clock_quality_gate()`;
5. if the gate passes, call `_wait_until(t0)` using exchange time derived from `_clock_offset_ms`.

This has two consequences:

### Consequence 1. Binary Skip Is Overused

The gate is currently strict enough that moderate REST jitter on `Bybit` can reject too many otherwise usable trades.

### Consequence 2. Passing the Gate Still Does Not Guarantee Safe Timing

Even if the gate passes, the waiting path still depends on an offset estimate that can be optimistic.

That means:

- the system may still submit early;
- the gate and the wait path are solving different problems;
- production risk remains even when `NO_TRADE` frequency is high.

## Root Cause

The code currently treats clock sync as an estimation problem:

- "what is the best single offset estimate?"

But the business problem is asymmetric:

- being a little late is usually acceptable;
- being early is unacceptable because it can flip funding outcome.

For asymmetric risk, the wait path must be conservative.

## Recommended Approach

### Core Idea

Split timing into two concepts:

- `median_offset_ms`
  - diagnostic / informational estimate of exchange offset;
- `safe_offset_ms`
  - conservative lower-bound offset used for pre-`T0` waiting.

Only `safe_offset_ms` should control the final wait before order submission.

## Safe Offset Model

For each sync sample, the executor already has:

- `offset_ms`
- `sync_rtt_ms`

For `T0` safety, each sample should produce a conservative lower-bound estimate of exchange offset:

`offset_lower_bound_ms = offset_ms - (sync_rtt_ms / 2) - safety_margin_ms`

Where:

- `sync_rtt_ms / 2` approximates uncertainty from the midpoint assumption;
- `safety_margin_ms` is an explicit anti-early-entry buffer.

Then:

- `safe_offset_ms = min(offset_lower_bound_ms across samples)`

This makes the wait path intentionally conservative.

### Why `min(lower_bound)` Instead of `median`

Because the objective is not "best estimate of now".
The objective is:

- do not act before exchange `T0`.

Using the minimum lower bound means the executor only assumes exchange time has advanced when it is safe to do so under sampled uncertainty.

## Waiting Logic

### Current

`_wait_until()` uses:

- `exchange_now = local_now + _clock_offset_ms`

### New

Before `T0`, `_wait_until()` must use:

- `exchange_now_safe = local_now + safe_offset_ms`

This means:

- if sync samples are noisy, the executor waits longer;
- the system naturally biases away from early submission;
- fewer trades should be skipped purely to defend against a risk that the wait path can now absorb directly.

## Clock Quality Gate Changes

The gate should remain, but its role changes.

### Current Gate Role

The current gate is acting as both:

- timing safety mechanism;
- data-quality mechanism.

That is too much responsibility for one binary decision.

### New Gate Role

After introducing `safe_offset_ms`, the gate should only reject clearly unsafe or unusable timing states.

Recommended hard-fail conditions:

- too few valid samples;
- extremely bad RTT;
- extremely large offset instability;
- missing diagnostics that prevent constructing a safe wait bound.

Moderate jitter should become:

- warning / degraded timing;
- but not automatic `NO_TRADE`.

## Threshold Strategy

Do not keep current thresholds unchanged after moving to `safe_offset_ms`.

Recommended starting values:

- `T0_MAX_SYNC_RTT_MS = 250`
- `T0_MAX_CLOCK_UNCERTAINTY_MS = 80`
- new `T0_EARLY_ENTRY_SAFETY_MARGIN_MS = 20-30`

These are starting points, not final truths. The important change is structural:

- safe waiting first;
- threshold tuning second.

## Logging

The executor should log both diagnostic and safety timing views.

The final sync log should include at least:

- `median_offset_ms`
- `safe_offset_ms`
- `sync_rtt_ms`
- `best_sync_rtt_ms`
- `worst_sync_rtt_ms`
- `clock_uncertainty_ms`
- `sync_sample_count`
- `early_entry_safety_margin_ms`

When the gate soft-passes under degraded conditions, log:

- `CLOCK_QUALITY_WARN`

When the gate hard-fails, keep:

- `CLOCK_QUALITY_GATE`

This separation is important for tuning and for post-trade analysis.

## Implementation Shape

### `TradeExecutor`

Add explicit fields for:

- `self._safe_clock_offset_ms`
- optional raw sample storage for diagnostics

Update `_run_clock_sync_samples()` to compute:

- `median_offset_ms`
- `safe_offset_ms`
- uncertainty metrics

Update `_wait_until()` so the final pre-`T0` wait uses:

- `safe_offset_ms`

Keep existing general clock sync wiring and diagnostics retrieval.

### `config.py`

Add:

- `T0_EARLY_ENTRY_SAFETY_MARGIN_MS`

Adjust defaults for:

- `T0_MAX_SYNC_RTT_MS`
- `T0_MAX_CLOCK_UNCERTAINTY_MS`

## Testing Strategy

New tests should cover:

### 1. Conservative Wait Bound

Given noisy sync samples, the executor should choose a `safe_offset_ms` that is less optimistic than `median_offset_ms`.

### 2. No Early Submit Bias

The final timing path should wait according to the conservative offset rather than the median estimate.

### 3. Moderate Jitter No Longer Causes Excessive `NO_TRADE`

A sample set with moderate jitter but still usable lower-bound timing should proceed.

### 4. Clearly Bad Sync Still Rejects

A sample set with very poor RTT or instability should still end as `NO_TRADE`.

### 5. Logs Include Safety Timing Fields

`T0_CLOCK_SYNC` logs should include both diagnostic and safe timing values.

## Risks

### Slightly Later Entry

This design intentionally biases later rather than earlier.

That means:

- some trades may enter a few milliseconds later than before;
- but that is acceptable relative to the cost of entering before funding cutoff.

### Over-Conservative Safety Margin

If `T0_EARLY_ENTRY_SAFETY_MARGIN_MS` is too large, entries may become unnecessarily late.

This must be tuned from logs, not guessed indefinitely.

### Incomplete Exchange-Time Ground Truth

Even with this design, local timing cannot fully guarantee exchange-internal ordering.

But it materially improves safety because it eliminates optimism in the local wait model.

## Acceptance Criteria

- the executor no longer waits for `T0` using an optimistic median offset alone;
- a conservative `safe_offset_ms` exists and is used in the final pre-`T0` wait path;
- moderate `Bybit` sync jitter no longer causes frequent false `NO_TRADE`;
- clearly poor sync quality still blocks trades;
- logs expose both median and safe timing views for diagnosis;
- the design reduces the risk of submitting before exchange-side `T0`.

## Recommendation

Implement this in two parts:

1. change timing semantics first:
   - add `safe_offset_ms`
   - use it in final wait logic
2. then tune thresholds based on the new behavior

Do not invert that order.
If thresholds are relaxed before the timing model becomes conservative, the system may reintroduce the original early-entry funding bug.
