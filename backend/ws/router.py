import json

from ws.contracts.common import build_error_response, build_response


class WsRouter:
    def __init__(self, routes: dict[str, object]):
        self._routes = routes
        self._message_types = frozenset(routes)

    @property
    def message_types(self) -> frozenset[str]:
        return self._message_types

    def can_handle(self, message_type: str) -> bool:
        return message_type in self._message_types

    async def handle_message(self, ctx, ws, raw_message: str):
        try:
            message = json.loads(raw_message)
        except json.JSONDecodeError:
            response = build_error_response("Invalid JSON message")
            await self._send(ws, response)
            return response

        message_type = str(message.get("type", "") or "")
        data = message.get("data", {}) or {}
        request_id = message.get("request_id", "")
        if not self.can_handle(message_type):
            response = build_error_response(f"Unknown message type: {message_type}", request_id=request_id)
            await self._send(ws, response)
            return response
        handler = self._routes[message_type]

        response_holder: dict[str, object] = {}

        async def reply(resp_type: str, resp_data: dict):
            response = build_response(resp_type, resp_data, request_id=request_id)
            response_holder["value"] = response
            await self._send(ws, response)

        await handler(ctx, ws, data, reply)
        return response_holder.get("value")

    async def _send(self, ws, response: dict):
        if ws is None:
            return
        sender = getattr(ws, "send_json", None)
        if callable(sender):
            await sender(response)
