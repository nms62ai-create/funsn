from ws.contracts.funding import build_funding_update_payload


def _serialize_rates(rates) -> list[dict]:
    return [rate.to_dict() if hasattr(rate, "to_dict") else rate for rate in rates]


async def handle_get_funding(ctx, ws, data, reply):
    rates = ctx.funding_monitor.get_current_rates()
    await reply(
        "funding_update",
        build_funding_update_payload(_serialize_rates(rates), ctx.funding_monitor.threshold),
    )


async def handle_set_threshold(ctx, ws, data, reply):
    threshold = float(data.get("threshold", -0.004))
    ctx.funding_monitor.set_threshold(threshold)
    rates = await ctx.funding_monitor.poll_now()
    await reply(
        "funding_update",
        build_funding_update_payload(_serialize_rates(rates), threshold),
    )


async def handle_refresh_funding(ctx, ws, data, reply):
    rates = await ctx.funding_monitor.poll_now()
    await reply(
        "funding_update",
        build_funding_update_payload(_serialize_rates(rates), ctx.funding_monitor.threshold),
    )
