from ws.contracts.history import build_history_payload, build_logs_payload


async def handle_get_history(ctx, ws, data, reply):
    limit = int(data.get("limit", 100))
    offset = int(data.get("offset", 0))
    trades = await ctx.db.get_trades(limit=limit, offset=offset)
    total = await ctx.db.get_trade_count()
    await reply("history", build_history_payload(trades, total))


async def handle_get_logs(ctx, ws, data, reply):
    limit = int(data.get("limit", 200))
    logs = await ctx.db.get_logs(limit=limit)
    await reply("logs", build_logs_payload(logs))
