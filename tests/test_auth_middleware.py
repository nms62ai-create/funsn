import asyncio

from auth.middleware import auth_middleware


class _DummyRequest(dict):
    def __init__(self, path: str, headers=None, cookies=None):
        super().__init__()
        self.path = path
        self.headers = headers or {}
        self.cookies = cookies or {}


def test_auth_middleware_allows_websocket_handshake_without_http_auth():
    async def scenario():
        called = {"value": False}

        async def handler(request):
            called["value"] = True
            return "ok"

        request = _DummyRequest("/ws")
        result = await auth_middleware(request, handler)

        assert called["value"] is True
        assert result == "ok"

    asyncio.run(scenario())
