from datetime import datetime, timezone, timedelta

from ws.contracts.trading import build_active_tasks_payload, build_task_id_payload


def _create_l1_payload(data: dict) -> dict:
    payload = dict(data)
    payload.update({
        "lc_ladder_count": 3,
        "lc_ladder_weights": [0.2, 0.3, 0.5],
        "lc_placement_offset_ms": max(
            0,
            int(data.get("lc_placement_offset_ms", 100) or 100),
        ),
        "lc_stop_loss_pct": 0.01,
        "lc_take_profit_factor": 0.8,
        "lc_profit_activation": 0.0,
        "lc_profit_lock": 0.0,
        "lc_zone_width_pct": 0.8,
        "lc_blackout_s": 1.0,
        "lc_history_source": "all",
        "lc_heatmap_threshold": 8.0,
        "lc_management_timeout_s": 3.0,
        "lc_safety_wait_s": 1.0,
    })
    return payload


def _create_w_payload(data: dict) -> dict:
    payload = dict(data)
    sdk_mode = str(data.get("wall_sdk_mode", "log_only") or "log_only").lower()
    if sdk_mode not in {"off", "log_only", "guard"}:
        raise ValueError("wall_sdk_mode must be off, log_only, or guard")

    entry_window_ms = int(data.get("wall_entry_window_ms", 250) or 250)
    if entry_window_ms < 50 or entry_window_ms > 1000:
        raise ValueError("wall_entry_window_ms must be between 50 and 1000")

    min_bid_multiplier = float(data.get("wall_min_bid_multiplier", 2.5) or 2.5)
    if min_bid_multiplier < 1.0:
        raise ValueError("wall_min_bid_multiplier must be >= 1.0")

    position_timeout = float(data.get("wall_position_timeout_seconds", 15.0) or 15.0)
    if position_timeout < 1.0 or position_timeout > 60.0:
        raise ValueError("wall_position_timeout_seconds must be between 1 and 60")

    payload.update({
        "wall_baseline_seconds": float(data.get("wall_baseline_seconds", 20.0) or 20.0),
        "wall_entry_window_ms": entry_window_ms,
        "wall_danger_window_seconds": float(data.get("wall_danger_window_seconds", 2.0) or 2.0),
        "wall_position_timeout_seconds": position_timeout,
        "wall_baseline_band_pct": float(data.get("wall_baseline_band_pct", 1.0) or 1.0),
        "wall_min_bid_multiplier": min_bid_multiplier,
        "wall_ioc_offset_pct": float(data.get("wall_ioc_offset_pct", 0.03) or 0.03),
        "wall_min_drop_pct": float(data.get("wall_min_drop_pct", 0.0) or 0.0),
        "wall_sdk_mode": sdk_mode,
    })
    return payload


async def handle_create_task(ctx, ws, data, reply):
    strategy = str(data.get("strategy", "A") or "A").upper()
    if strategy == "L1":
        data = _create_l1_payload(data)
    elif strategy == "W":
        try:
            data = _create_w_payload(data)
        except ValueError as exc:
            await reply("error", {"message": str(exc)})
            return

    t0_str = data.get("t0_time", "")
    today = datetime.now(timezone.utc).date()
    try:
        if "." in t0_str:
            t0_time_part = datetime.strptime(t0_str, "%H:%M:%S.%f").time()
        else:
            t0_time_part = datetime.strptime(t0_str, "%H:%M:%S").time()
        t0 = datetime.combine(today, t0_time_part, tzinfo=timezone.utc)
        if t0 < datetime.now(timezone.utc):
            t0 += timedelta(days=1)
    except ValueError:
        await reply("error", {"message": f"Invalid T0 time format: {t0_str}"})
        return

    task = await ctx.task_manager.create_task(
        exchange=data.get("exchange", "binance"),
        symbol=data.get("symbol", ""),
        t0_time=t0,
        quantity=float(data.get("quantity", 0)),
        quantity_mode=str(data.get("quantity_mode", "coin") or "coin"),
        funding_rate=float(data.get("funding_rate", 0)),
        strategy=strategy,
        leverage=int(data.get("leverage", 1)),
        ff_pct=float(data.get("ff_pct", 0) or 0),
        lc_ladder_count=int(data.get("lc_ladder_count", 3)),
        lc_ladder_weights=data.get("lc_ladder_weights", [0.2, 0.3, 0.5]),
        lc_placement_offset_ms=max(
            0,
            int(
                data.get(
                    "lc_placement_offset_ms",
                    0 if data.get("lc_placement_timing") == "T0" else 100,
                ) or 0
            ),
        ),
        lc_stop_loss_pct=float(data.get("lc_stop_loss_pct", 0.02)),
        lc_take_profit_factor=float(data.get("lc_take_profit_factor", 0.8)),
        lc_profit_activation=float(data.get("lc_profit_activation", 0.5)),
        lc_profit_lock=float(data.get("lc_profit_lock", 0.5)),
        lc_zone_width_pct=float(data.get("lc_zone_width_pct", 0.5)),
        lc_blackout_s=float(data.get("lc_blackout_s", 3.0)),
        lc_test_mode=bool(data.get("lc_test_mode", False)),
        lc_test_drop_multiple=float(data.get("lc_test_drop_multiple", 1.0)),
        lc_history_source=str(data.get("lc_history_source", "symbol")),
        lc_heatmap_threshold=float(data.get("lc_heatmap_threshold", 8.0)),
        lc_management_timeout_s=float(data.get("lc_management_timeout_s", 60.0 * 5)),
        wall_baseline_seconds=float(data.get("wall_baseline_seconds", 20.0)),
        wall_entry_window_ms=int(data.get("wall_entry_window_ms", 250)),
        wall_danger_window_seconds=float(data.get("wall_danger_window_seconds", 2.0)),
        wall_position_timeout_seconds=float(data.get("wall_position_timeout_seconds", 15.0)),
        wall_baseline_band_pct=float(data.get("wall_baseline_band_pct", 1.0)),
        wall_min_bid_multiplier=float(data.get("wall_min_bid_multiplier", 2.5)),
        wall_ioc_offset_pct=float(data.get("wall_ioc_offset_pct", 0.03)),
        wall_min_drop_pct=float(data.get("wall_min_drop_pct", 0.0)),
        wall_sdk_mode=str(data.get("wall_sdk_mode", "log_only")),
    )
    if data.get("auto_start"):
        await ctx.task_manager.start_task(task["id"])
        task = {**task, "state": "MONITORING"}
    await reply("task_created", task)


async def handle_start_task(ctx, ws, data, reply):
    task_id = data.get("task_id", "")
    await ctx.task_manager.start_task(task_id)
    await reply("task_started", build_task_id_payload(task_id))


async def handle_stop_task(ctx, ws, data, reply):
    task_id = data.get("task_id", "")
    try:
        await ctx.task_manager.stop_task(task_id, flatten=True)
    except ValueError as exc:
        if "Task not found" not in str(exc):
            raise
    await reply("task_stopped", build_task_id_payload(task_id))


async def handle_emergency_stop(ctx, ws, data, reply):
    result = await ctx.task_manager.emergency_stop()
    await reply("emergency_stopped", result)


async def handle_get_active_tasks(ctx, ws, data, reply):
    tasks = ctx.task_manager.get_active_tasks()
    await reply("active_tasks", build_active_tasks_payload(tasks))
