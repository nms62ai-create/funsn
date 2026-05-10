import asyncio
import json

import main


class _GoodWs:
    def __init__(self):
        self.messages = []

    async def send_str(self, message: str):
        self.messages.append(message)


class _BadWs:
    async def send_str(self, message: str):
        raise RuntimeError("socket closed")


def test_ws_broadcast_keeps_working_clients_and_drops_broken_ones():
    async def scenario():
        good = _GoodWs()
        bad = _BadWs()
        main.ws_clients = {good, bad}

        await main.ws_broadcast("funding_update", {"value": 1})

        assert len(good.messages) == 1
        assert json.loads(good.messages[0])["type"] == "funding_update"
        assert good in main.ws_clients
        assert bad not in main.ws_clients

    asyncio.run(scenario())
