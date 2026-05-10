import asyncio
from datetime import datetime, timezone

from core.spread_symbol_registry import SpreadSymbolRecord
from storage.crypto import KeyVault
from storage.database import Database
from storage.spread_models import (
    SpreadCandle,
    SpreadPosition,
    SpreadPositionLeg,
    SpreadSignalState,
)
from storage.spread_repository import SpreadRepository


def test_spread_repository_upserts_symbol_map_and_reads_active_records(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        await repo.upsert_symbol_map([
            SpreadSymbolRecord(
                canonical_symbol="BTCUSDT",
                base_asset="BTC",
                quote_asset="USDT",
                contract_type="PERPETUAL",
                binance_symbol="BTCUSDT",
                bybit_symbol="BTCUSDT",
                is_active=True,
            ),
            SpreadSymbolRecord(
                canonical_symbol="ETHUSDT",
                base_asset="ETH",
                quote_asset="USDT",
                contract_type="PERPETUAL",
                binance_symbol="ETHUSDT",
                bybit_symbol="ETHUSDT",
                is_active=False,
            ),
        ])

        active = await repo.get_active_symbol_map()
        await db.close()

        assert len(active) == 1
        assert active[0].canonical_symbol == "BTCUSDT"

    asyncio.run(scenario())


def test_spread_repository_upserts_candles_events_and_threshold(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        candle = SpreadCandle(
            canonical_symbol="BTCUSDT",
            timeframe="5m",
            bucket_start_ts=datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc),
            raw_spread_pct_open=0.42,
            raw_spread_pct_high=0.71,
            raw_spread_pct_low=0.35,
            raw_spread_pct_close=0.51,
            exec_lb_sb_pct_close=0.46,
            exec_lby_sbn_pct_close=-0.62,
            binance_last_close=65010.0,
            bybit_last_close=65330.0,
            sample_count=3,
        )
        event = SpreadSignalState(
            canonical_symbol="BTCUSDT",
            spread_type="executable",
            direction="LONG_BINANCE_SHORT_BYBIT",
            threshold_pct=0.6,
            started_at=datetime(2026, 4, 13, 12, 0, tzinfo=timezone.utc),
            qualified_at=datetime(2026, 4, 13, 12, 1, tzinfo=timezone.utc),
            last_seen_at=datetime(2026, 4, 13, 12, 2, tzinfo=timezone.utc),
            latest_spread_pct=0.82,
            peak_spread_pct=0.91,
            duration_seconds=120,
            is_active=True,
        )

        await repo.upsert_candles([candle])
        await repo.save_event(event)
        await repo.set_threshold(0.8)

        candles = await repo.get_candles("BTCUSDT", "5m", limit=10)
        events = await repo.get_active_events()
        threshold = await repo.get_threshold(default=0.6)
        await db.close()

        assert len(candles) == 1
        assert candles[0].raw_spread_pct_close == 0.51
        assert len(events) == 1
        assert events[0].direction == "LONG_BINANCE_SHORT_BYBIT"
        assert threshold == 0.8

    asyncio.run(scenario())


def test_spread_repository_persists_active_positions_with_legs_and_closed_history(tmp_path):
    async def scenario():
        db = Database(tmp_path / "spread-execution.db", KeyVault(tmp_path / "master.key"))
        await db.connect()
        repo = SpreadRepository(db)

        opened_at = datetime(2026, 4, 19, 10, 0, tzinfo=timezone.utc)
        closed_at = datetime(2026, 4, 19, 10, 7, tzinfo=timezone.utc)

        position = SpreadPosition(
            id="pos-1",
            canonical_symbol="BTCUSDT",
            direction="BUY_SPREAD",
            status="OPEN",
            opened_at=opened_at,
            closed_at=None,
            entry_notional_usdt=1000.0,
            entry_spread_pct=0.75,
            realized_pnl=0.0,
            total_fees=1.2,
            net_pnl=-1.2,
            legs=[
                SpreadPositionLeg(
                    position_id="pos-1",
                    leg_role="LONG",
                    exchange="binance",
                    symbol="BTCUSDT",
                    side="BUY",
                    leverage=3,
                    target_quantity=0.01,
                    entry_limit_price=65000.0,
                    entry_order_id="bn-open",
                    entry_filled_quantity=0.01,
                    entry_average_price=64995.0,
                    close_order_id=None,
                    close_filled_quantity=0.0,
                    close_average_price=None,
                    realized_pnl=0.0,
                    total_fees=0.6,
                    status="OPEN",
                ),
                SpreadPositionLeg(
                    position_id="pos-1",
                    leg_role="SHORT",
                    exchange="bybit",
                    symbol="BTCUSDT",
                    side="SELL",
                    leverage=3,
                    target_quantity=0.01,
                    entry_limit_price=65080.0,
                    entry_order_id="by-open",
                    entry_filled_quantity=0.01,
                    entry_average_price=65085.0,
                    close_order_id=None,
                    close_filled_quantity=0.0,
                    close_average_price=None,
                    realized_pnl=0.0,
                    total_fees=0.6,
                    status="OPEN",
                ),
            ],
        )

        await repo.upsert_spread_position(position)
        active = await repo.get_active_spread_positions()

        position.status = "CLOSED"
        position.closed_at = closed_at
        position.realized_pnl = 14.4
        position.total_fees = 2.7
        position.net_pnl = 11.7
        position.legs[0].close_order_id = "bn-close"
        position.legs[0].close_filled_quantity = 0.01
        position.legs[0].close_average_price = 65110.0
        position.legs[0].realized_pnl = 1.15
        position.legs[0].status = "CLOSED"
        position.legs[1].close_order_id = "by-close"
        position.legs[1].close_filled_quantity = 0.01
        position.legs[1].close_average_price = 64910.0
        position.legs[1].realized_pnl = 13.25
        position.legs[1].status = "CLOSED"

        await repo.upsert_spread_position(position)
        history = await repo.get_spread_position_history(limit=20)
        await db.close()

        assert len(active) == 1
        assert active[0].id == "pos-1"
        assert active[0].status == "OPEN"
        assert len(active[0].legs) == 2
        assert active[0].legs[0].entry_order_id == "bn-open"
        assert history[0].id == "pos-1"
        assert history[0].status == "CLOSED"
        assert history[0].closed_at == closed_at
        assert history[0].realized_pnl == 14.4
        assert history[0].total_fees == 2.7
        assert history[0].net_pnl == 11.7
        assert history[0].legs[1].close_order_id == "by-close"

    asyncio.run(scenario())
