import asyncio

from storage.crypto import KeyVault
from storage.database import Database
from storage.models import TradeRecord


def test_database_persists_trade_note(tmp_path):
    async def scenario():
        vault = KeyVault(tmp_path / "master.key")
        db = Database(tmp_path / "trade-note.db", vault)
        await db.connect()
        try:
            trade_id = await db.save_trade(
                TradeRecord(
                    exchange="bybit",
                    symbol="RAVEUSDT",
                    side="SELL",
                    quantity=3.0,
                    funding_rate=0.02,
                    strategy="A",
                    leverage=10,
                    status="NO_TRADE",
                    note="Clock quality gate: clock_uncertainty_ms=67",
                    t0_time="2026-04-16T09:00:00+00:00",
                    executed_at="2026-04-16T08:59:58+00:00",
                    duration_ms=100,
                )
            )

            rows = await db.get_trades(limit=10, offset=0)

            assert trade_id > 0
            assert rows[0]["note"] == "Clock quality gate: clock_uncertainty_ms=67"
        finally:
            await db.close()

    asyncio.run(scenario())
