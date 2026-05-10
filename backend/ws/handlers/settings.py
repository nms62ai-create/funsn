from ws.contracts.settings import (
    build_api_keys_deleted_payload,
    build_api_keys_saved_payload,
    build_connection_status_payload,
    build_exchange_status_payload,
    build_password_changed_payload,
    build_settings_payload,
    build_telegram_saved_payload,
    build_telegram_test_payload,
)


async def handle_save_api_keys(ctx, ws, data, reply):
    exchange_name = data.get("exchange", "")
    public_key = data.get("public_key", "")
    secret_key = data.get("secret_key", "")
    if not (exchange_name and public_key and secret_key):
        await reply("error", {"message": "Missing API key fields"})
        return

    await ctx.db.save_api_keys(exchange_name, public_key, secret_key)
    if exchange_name in ctx.exchanges:
        ctx.exchanges[exchange_name].set_credentials(public_key, secret_key)
    await reply("api_keys_saved", build_api_keys_saved_payload(exchange_name))


async def handle_get_exchanges_status(ctx, ws, data, reply):
    statuses = ctx.funding_monitor.get_exchanges_status()
    keys_status = await ctx.db.get_all_exchanges_status()
    await reply("exchanges_status", build_exchange_status_payload(statuses, keys_status))


async def handle_delete_api_keys(ctx, ws, data, reply):
    exchange_name = data.get("exchange", "")
    await ctx.db.delete_api_keys(exchange_name)
    if exchange_name in ctx.exchanges:
        ctx.exchanges[exchange_name].set_credentials("", "")
    await reply("api_keys_deleted", build_api_keys_deleted_payload(exchange_name))


async def handle_save_telegram(ctx, ws, data, reply):
    bot_token = data.get("bot_token", "").strip()
    chat_id = data.get("chat_id", "").strip()
    alert_minutes = data.get("alert_minutes", "30, 5")
    if not bot_token:
        bot_token = await ctx.db.get_setting("telegram_bot_token")
    if not chat_id:
        chat_id = await ctx.db.get_setting("telegram_chat_id")
    await ctx.db.set_setting("telegram_bot_token", bot_token)
    await ctx.db.set_setting("telegram_chat_id", chat_id)
    await ctx.db.set_setting("telegram_alert_minutes", alert_minutes)
    ctx.notifier.configure(bot_token, chat_id)
    await reply("telegram_saved", build_telegram_saved_payload(ctx.notifier.is_enabled))


async def handle_test_telegram(ctx, ws, data, reply):
    ok = await ctx.notifier.test_connection()
    await reply("telegram_test", build_telegram_test_payload(ok))


async def handle_get_settings(ctx, ws, data, reply):
    tg_token = await ctx.db.get_setting("telegram_bot_token")
    tg_chat = await ctx.db.get_setting("telegram_chat_id")
    alert_mins = await ctx.db.get_setting("telegram_alert_minutes", "30, 5")
    await reply(
        "settings",
        build_settings_payload(bool(tg_token and tg_chat), alert_mins),
    )


async def handle_change_password(ctx, ws, data, reply):
    username = data.get("username", "admin")
    old_pw = data.get("old_password", "")
    new_pw = data.get("new_password", "")
    try:
        await ctx.auth.change_password(username, old_pw, new_pw)
        await reply("password_changed", build_password_changed_payload(True))
    except ValueError as exc:
        await reply("error", {"message": str(exc)})


async def handle_get_connection_status(ctx, ws, data, reply):
    statuses = ctx.funding_monitor.get_exchanges_status()
    await reply("connection_status", build_connection_status_payload(statuses))
