import config
from ws.contracts.spread import build_spread_overview_payload


async def _build_runtime_spread_overview_payload(ctx) -> dict:
    live_ws = getattr(ctx.spread_live_bridge, "state_payload", {
        "canonical_symbol": None,
        "connection_state": "Disconnected",
        "is_valid": False,
        "is_stale": False,
    })
    if not ctx.spread_monitor or not getattr(ctx.spread_monitor, "is_started", False):
        return build_spread_overview_payload(
            qualified_items=[],
            live_items=[],
            threshold_pct=getattr(ctx.spread_monitor, "threshold_pct", config.DEFAULT_SPREAD_THRESHOLD_PCT),
            scanner_started=False,
            live_ws=live_ws,
        )

    warm_pool = getattr(ctx, "spread_warm_pool", None)
    if warm_pool:
        top_candidates_getter = getattr(ctx.spread_monitor, "get_top_candidates", None)
        if callable(top_candidates_getter):
            live_candidates = await top_candidates_getter(limit=getattr(warm_pool, "max_symbols", 5))
        else:
            live_candidates = await ctx.spread_monitor.get_live_overview(limit=getattr(warm_pool, "max_symbols", 5))
        warm_pool.update_candidates(
            live_candidates,
            snapshot_getter=getattr(ctx.spread_monitor, "get_latest_snapshot", None),
        )

    qualified_items = await ctx.spread_monitor.get_overview()
    live_items = await ctx.spread_monitor.get_live_overview()
    return build_spread_overview_payload(
        qualified_items=qualified_items,
        live_items=live_items,
        threshold_pct=getattr(ctx.spread_monitor, "threshold_pct", config.DEFAULT_SPREAD_THRESHOLD_PCT),
        scanner_started=True,
        live_ws=live_ws,
    )


async def handle_get_spread_overview(ctx, ws, data, reply):
    await reply("spread_overview_update", await _build_runtime_spread_overview_payload(ctx))


async def handle_start_spread_scanner(ctx, ws, data, reply):
    if not ctx.spread_monitor:
        await reply("error", {"message": "Spread scanner unavailable"})
        return
    if not getattr(ctx.spread_monitor, "is_started", False):
        await ctx.spread_monitor.start()
    await reply("spread_scanner_started", await _build_runtime_spread_overview_payload(ctx))


async def handle_stop_spread_scanner(ctx, ws, data, reply):
    if not ctx.spread_monitor:
        await reply("error", {"message": "Spread scanner unavailable"})
        return
    if getattr(ctx.spread_monitor, "is_started", False):
        await ctx.spread_monitor.stop()
    await reply("spread_scanner_stopped", await _build_runtime_spread_overview_payload(ctx))


async def handle_connect_spread_ws(ctx, ws, data, reply):
    if not ctx.spread_live_bridge:
        await reply("error", {"message": "Spread live bridge unavailable"})
        return
    canonical_symbol = str(data.get("canonical_symbol", "")).upper()
    warm_pool = getattr(ctx, "spread_warm_pool", None)
    if warm_pool:
        warm_pool.set_selected_symbol(canonical_symbol)
        if ctx.spread_monitor and getattr(ctx.spread_monitor, "is_started", False):
            top_candidates_getter = getattr(ctx.spread_monitor, "get_top_candidates", None)
            if callable(top_candidates_getter):
                live_candidates = await top_candidates_getter(limit=getattr(warm_pool, "max_symbols", 5))
            else:
                live_candidates = await ctx.spread_monitor.get_live_overview(limit=getattr(warm_pool, "max_symbols", 5))
            warm_pool.update_candidates(
                live_candidates,
                snapshot_getter=getattr(ctx.spread_monitor, "get_latest_snapshot", None),
            )
    spread_execution_service = getattr(ctx, "spread_execution_service", None)
    prewarm_symbol = getattr(spread_execution_service, "prewarm_symbol", None)
    if callable(prewarm_symbol):
        payload_task = prewarm_symbol(canonical_symbol)
        if hasattr(payload_task, "__await__"):
            import asyncio
            asyncio.create_task(payload_task)
    payload = await ctx.spread_live_bridge.connect(canonical_symbol)
    await reply("spread_ws_connected", payload)


async def handle_disconnect_spread_ws(ctx, ws, data, reply):
    if not ctx.spread_live_bridge:
        await reply("error", {"message": "Spread live bridge unavailable"})
        return
    payload = await ctx.spread_live_bridge.disconnect()
    await reply("spread_ws_disconnected", payload)


async def handle_get_spread_history(ctx, ws, data, reply):
    canonical_symbol = str(data.get("canonical_symbol", "")).upper()
    timeframe = str(data.get("timeframe", "5m") or "5m")
    limit = int(data.get("limit", 200))
    payload = await ctx.spread_monitor.get_history(canonical_symbol, timeframe, limit=limit)
    await reply("spread_history_response", payload)


async def handle_get_spread_chart(ctx, ws, data, reply):
    canonical_symbol = str(data.get("canonical_symbol", "")).upper()
    resolution = str(data.get("resolution", "5m") or "5m")
    range_key = str(data.get("range", "1d") or "1d")
    from_ts = data.get("from_ts")
    to_ts = data.get("to_ts")
    payload = await ctx.spread_chart_service.get_chart(
        canonical_symbol,
        resolution,
        range_key,
        from_ts=from_ts,
        to_ts=to_ts,
    )
    await reply("spread_chart_response", payload)


async def handle_get_spread_symbol_details(ctx, ws, data, reply):
    canonical_symbol = str(data.get("canonical_symbol", "")).upper()
    timeframe = str(data.get("timeframe", "5m") or "5m")
    limit = int(data.get("limit", 200))
    payload = await ctx.spread_monitor.get_symbol_details(
        canonical_symbol,
        timeframe=timeframe,
        limit=limit,
    )
    await reply("spread_symbol_details", payload)


async def handle_get_spread_settings(ctx, ws, data, reply):
    await reply("spread_settings", {
        "threshold_pct": getattr(ctx.spread_monitor, "threshold_pct", config.DEFAULT_SPREAD_THRESHOLD_PCT),
        "scanner_started": bool(ctx.spread_monitor and getattr(ctx.spread_monitor, "is_started", False)),
    })


async def handle_set_spread_threshold(ctx, ws, data, reply):
    threshold = float(data.get("threshold", config.DEFAULT_SPREAD_THRESHOLD_PCT))
    await ctx.spread_monitor.set_threshold(threshold)
    await reply("spread_settings", {"threshold_pct": threshold})
