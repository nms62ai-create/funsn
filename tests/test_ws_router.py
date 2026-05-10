import asyncio
from importlib import import_module
from importlib.util import find_spec


def _safe_find_spec(module_name: str):
    try:
        return find_spec(module_name)
    except ModuleNotFoundError:
        return None


def test_router_dispatches_by_message_type():
    async def scenario():
        assert _safe_find_spec("ws.router") is not None
        router_module = import_module("ws.router")
        router = router_module.WsRouter({})
        called = {}

        async def handler(ctx, ws, data, reply):
            called["ctx"] = ctx
            called["ws"] = ws
            called["data"] = data
            await reply("ok", {"value": 1})

        router = router_module.WsRouter({"ping": handler})
        response = await router.handle_message(
            ctx="ctx-value",
            ws="ws-value",
            raw_message='{"type":"ping","data":{"x":1}}',
        )

        assert response == {"type": "ok", "data": {"value": 1}}
        assert called == {
            "ctx": "ctx-value",
            "ws": "ws-value",
            "data": {"x": 1},
        }

    asyncio.run(scenario())


def test_app_context_holds_core_runtime_dependencies():
    assert _safe_find_spec("app_context") is not None
    app_context_module = import_module("app_context")

    ctx = app_context_module.AppContext(
        db="db",
        task_manager="tm",
        exchanges={"binance": object()},
    )

    assert ctx.db == "db"
    assert ctx.task_manager == "tm"
    assert "binance" in ctx.exchanges


def test_router_returns_error_for_unknown_message_type():
    async def scenario():
        router_module = import_module("ws.router")
        router = router_module.WsRouter({})

        response = await router.handle_message(
            ctx=None,
            ws=None,
            raw_message='{"type":"unknown","data":{}}',
        )

        assert response["type"] == "error"
        assert "Unknown message type" in response["data"]["message"]

    asyncio.run(scenario())


def test_router_exposes_registered_message_types():
    router_module = import_module("ws.router")
    router = router_module.WsRouter({
        "ping": object(),
        "pong": object(),
    })

    assert router.can_handle("ping") is True
    assert router.can_handle("pong") is True
    assert router.can_handle("unknown") is False
    assert router.message_types == frozenset({"ping", "pong"})
