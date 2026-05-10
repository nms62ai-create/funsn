"""Repository layer for spread scanner persistence."""

from datetime import datetime

from core.spread_symbol_registry import SpreadSymbolRecord
from storage.spread_models import (
    SpreadCandle,
    SpreadExchangeCandle,
    SpreadPosition,
    SpreadPositionLeg,
    SpreadSignalState,
    SpreadTradeProfile,
)


class SpreadRepository:
    TERMINAL_POSITION_STATUSES = ("CLOSED", "ERROR")

    def __init__(self, db):
        self._db = db

    @property
    def _conn(self):
        return getattr(self._db, "_db", None)

    @staticmethod
    def _row_to_event(row) -> SpreadSignalState:
        return SpreadSignalState(
            canonical_symbol=row["canonical_symbol"],
            spread_type=row["spread_type"],
            direction=row["direction"],
            threshold_pct=row["threshold_pct"],
            started_at=datetime.fromisoformat(row["started_at"]),
            qualified_at=datetime.fromisoformat(row["qualified_at"]) if row["qualified_at"] else None,
            last_seen_at=datetime.fromisoformat(row["last_seen_at"]),
            ended_at=datetime.fromisoformat(row["ended_at"]) if row["ended_at"] else None,
            latest_spread_pct=row["latest_spread_pct"],
            peak_spread_pct=row["peak_spread_pct"],
            duration_seconds=row["duration_seconds"],
            is_active=bool(row["is_active"]),
            convergence_mode=row["convergence_mode"],
            converged_at=datetime.fromisoformat(row["converged_at"]) if row["converged_at"] else None,
            convergence_seconds=row["convergence_seconds"],
        )

    @staticmethod
    def _row_to_trade_profile(row) -> SpreadTradeProfile:
        return SpreadTradeProfile(
            canonical_symbol=row["canonical_symbol"],
            preferred_direction=row["preferred_direction"],
            notional_usdt=row["notional_usdt"],
            open_threshold_pct=row["open_threshold_pct"],
            close_threshold_pct=row["close_threshold_pct"],
            max_hold_minutes=row["max_hold_minutes"],
            execution_status=row["execution_status"],
        )

    @staticmethod
    def _row_to_exchange_candle(row) -> SpreadExchangeCandle:
        return SpreadExchangeCandle(
            exchange=row["exchange"],
            symbol=row["symbol"],
            resolution=row["resolution"],
            bucket_start_ts=datetime.fromisoformat(row["bucket_start_ts"]),
            open=row["open"],
            high=row["high"],
            low=row["low"],
            close=row["close"],
            volume=row["volume"],
            fetched_at=datetime.fromisoformat(row["fetched_at"]) if row["fetched_at"] else None,
        )

    @staticmethod
    def _row_to_position(row, legs: list[SpreadPositionLeg]) -> SpreadPosition:
        return SpreadPosition(
            id=row["id"],
            canonical_symbol=row["canonical_symbol"],
            direction=row["direction"],
            status=row["status"],
            opened_at=datetime.fromisoformat(row["opened_at"]),
            closed_at=datetime.fromisoformat(row["closed_at"]) if row["closed_at"] else None,
            entry_notional_usdt=row["entry_notional_usdt"],
            entry_spread_pct=row["entry_spread_pct"],
            realized_pnl=row["realized_pnl"],
            total_fees=row["total_fees"],
            net_pnl=row["net_pnl"],
            legs=legs,
        )

    @staticmethod
    def _row_to_position_leg(row) -> SpreadPositionLeg:
        return SpreadPositionLeg(
            position_id=row["position_id"],
            leg_role=row["leg_role"],
            exchange=row["exchange"],
            symbol=row["symbol"],
            side=row["side"],
            leverage=row["leverage"],
            target_quantity=row["target_quantity"],
            entry_limit_price=row["entry_limit_price"],
            entry_order_id=row["entry_order_id"],
            entry_filled_quantity=row["entry_filled_quantity"],
            entry_average_price=row["entry_average_price"],
            close_order_id=row["close_order_id"],
            close_filled_quantity=row["close_filled_quantity"],
            close_average_price=row["close_average_price"],
            realized_pnl=row["realized_pnl"],
            total_fees=row["total_fees"],
            status=row["status"],
        )

    async def upsert_symbol_map(self, records: list[SpreadSymbolRecord]) -> None:
        if self._conn is None:
            return
        for record in records:
            await self._conn.execute(
                """
                INSERT INTO spread_symbol_map (
                    canonical_symbol, base_asset, quote_asset, contract_type,
                    binance_symbol, bybit_symbol, okx_symbol, mexc_symbol,
                    bitget_symbol, bingx_symbol, is_active, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(canonical_symbol) DO UPDATE SET
                    base_asset = excluded.base_asset,
                    quote_asset = excluded.quote_asset,
                    contract_type = excluded.contract_type,
                    binance_symbol = excluded.binance_symbol,
                    bybit_symbol = excluded.bybit_symbol,
                    okx_symbol = excluded.okx_symbol,
                    mexc_symbol = excluded.mexc_symbol,
                    bitget_symbol = excluded.bitget_symbol,
                    bingx_symbol = excluded.bingx_symbol,
                    is_active = excluded.is_active,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (
                    record.canonical_symbol,
                    record.base_asset,
                    record.quote_asset,
                    record.contract_type,
                    record.binance_symbol,
                    record.bybit_symbol,
                    record.okx_symbol,
                    record.mexc_symbol,
                    record.bitget_symbol,
                    record.bingx_symbol,
                    1 if record.is_active else 0,
                ),
            )
        await self._conn.commit()

    async def get_active_symbol_map(self) -> list[SpreadSymbolRecord]:
        if self._conn is None:
            return []
        cursor = await self._conn.execute(
            """
            SELECT canonical_symbol, base_asset, quote_asset, contract_type,
                   binance_symbol, bybit_symbol, okx_symbol, mexc_symbol,
                   bitget_symbol, bingx_symbol, is_active
            FROM spread_symbol_map
            WHERE is_active = 1
            ORDER BY canonical_symbol
            """
        )
        rows = await cursor.fetchall()
        return [
            SpreadSymbolRecord(
                canonical_symbol=row["canonical_symbol"],
                base_asset=row["base_asset"],
                quote_asset=row["quote_asset"],
                contract_type=row["contract_type"],
                binance_symbol=row["binance_symbol"],
                bybit_symbol=row["bybit_symbol"],
                okx_symbol=row["okx_symbol"],
                mexc_symbol=row["mexc_symbol"],
                bitget_symbol=row["bitget_symbol"],
                bingx_symbol=row["bingx_symbol"],
                is_active=bool(row["is_active"]),
            )
            for row in rows
        ]

    async def upsert_candles(self, candles: list[SpreadCandle]) -> None:
        if self._conn is None:
            return
        for candle in candles:
            await self._conn.execute(
                """
                INSERT INTO spread_candles (
                    canonical_symbol, timeframe, bucket_start_ts,
                    raw_spread_pct_open, raw_spread_pct_high, raw_spread_pct_low, raw_spread_pct_close,
                    exec_lb_sb_pct_close, exec_lby_sbn_pct_close,
                    binance_last_close, bybit_last_close, sample_count, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(canonical_symbol, timeframe, bucket_start_ts) DO UPDATE SET
                    raw_spread_pct_open = excluded.raw_spread_pct_open,
                    raw_spread_pct_high = excluded.raw_spread_pct_high,
                    raw_spread_pct_low = excluded.raw_spread_pct_low,
                    raw_spread_pct_close = excluded.raw_spread_pct_close,
                    exec_lb_sb_pct_close = excluded.exec_lb_sb_pct_close,
                    exec_lby_sbn_pct_close = excluded.exec_lby_sbn_pct_close,
                    binance_last_close = excluded.binance_last_close,
                    bybit_last_close = excluded.bybit_last_close,
                    sample_count = excluded.sample_count,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (
                    candle.canonical_symbol,
                    candle.timeframe,
                    candle.bucket_start_ts.isoformat(),
                    candle.raw_spread_pct_open,
                    candle.raw_spread_pct_high,
                    candle.raw_spread_pct_low,
                    candle.raw_spread_pct_close,
                    candle.exec_lb_sb_pct_close,
                    candle.exec_lby_sbn_pct_close,
                    candle.binance_last_close,
                    candle.bybit_last_close,
                    candle.sample_count,
                ),
            )
        await self._conn.commit()

    async def get_candles(self, canonical_symbol: str, timeframe: str, limit: int = 100) -> list[SpreadCandle]:
        if self._conn is None:
            return []
        cursor = await self._conn.execute(
            """
            SELECT canonical_symbol, timeframe, bucket_start_ts,
                   raw_spread_pct_open, raw_spread_pct_high, raw_spread_pct_low, raw_spread_pct_close,
                   exec_lb_sb_pct_close, exec_lby_sbn_pct_close,
                   binance_last_close, bybit_last_close, sample_count
            FROM spread_candles
            WHERE canonical_symbol = ? AND timeframe = ?
            ORDER BY bucket_start_ts DESC
            LIMIT ?
            """,
            (canonical_symbol, timeframe, limit),
        )
        rows = await cursor.fetchall()
        return [
            SpreadCandle(
                canonical_symbol=row["canonical_symbol"],
                timeframe=row["timeframe"],
                bucket_start_ts=datetime.fromisoformat(row["bucket_start_ts"]),
                raw_spread_pct_open=row["raw_spread_pct_open"],
                raw_spread_pct_high=row["raw_spread_pct_high"],
                raw_spread_pct_low=row["raw_spread_pct_low"],
                raw_spread_pct_close=row["raw_spread_pct_close"],
                exec_lb_sb_pct_close=row["exec_lb_sb_pct_close"],
                exec_lby_sbn_pct_close=row["exec_lby_sbn_pct_close"],
                binance_last_close=row["binance_last_close"],
                bybit_last_close=row["bybit_last_close"],
                sample_count=row["sample_count"],
            )
            for row in rows
        ]

    async def save_event(self, event: SpreadSignalState) -> None:
        if self._conn is None:
            return
        await self._conn.execute(
            """
            INSERT INTO spread_events (
                canonical_symbol, spread_type, direction, threshold_pct,
                started_at, qualified_at, last_seen_at, ended_at,
                peak_spread_pct, latest_spread_pct, duration_seconds, is_active,
                convergence_mode, converged_at, convergence_seconds, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            """,
            (
                event.canonical_symbol,
                event.spread_type,
                event.direction,
                event.threshold_pct,
                event.started_at.isoformat(),
                event.qualified_at.isoformat() if event.qualified_at else None,
                event.last_seen_at.isoformat(),
                event.ended_at.isoformat() if event.ended_at else None,
                event.peak_spread_pct,
                event.latest_spread_pct,
                event.duration_seconds,
                1 if event.is_active else 0,
                event.convergence_mode,
                event.converged_at.isoformat() if event.converged_at else None,
                event.convergence_seconds,
            ),
        )
        await self._conn.commit()

    async def get_active_events(self) -> list[SpreadSignalState]:
        if self._conn is None:
            return []
        cursor = await self._conn.execute(
            """
            SELECT canonical_symbol, spread_type, direction, threshold_pct,
                   started_at, qualified_at, last_seen_at, ended_at,
                   peak_spread_pct, latest_spread_pct, duration_seconds, is_active,
                   convergence_mode, converged_at, convergence_seconds
            FROM spread_events
            WHERE is_active = 1
            ORDER BY last_seen_at DESC
            """
        )
        rows = await cursor.fetchall()
        return [self._row_to_event(row) for row in rows]

    async def get_recent_events(
        self,
        canonical_symbol: str,
        limit: int = 100,
        include_active: bool = True,
    ) -> list[SpreadSignalState]:
        if self._conn is None:
            return []
        where_clause = "WHERE canonical_symbol = ?"
        params: list = [canonical_symbol]
        if not include_active:
            where_clause += " AND is_active = 0"
        params.append(limit)
        cursor = await self._conn.execute(
            f"""
            SELECT canonical_symbol, spread_type, direction, threshold_pct,
                   started_at, qualified_at, last_seen_at, ended_at,
                   peak_spread_pct, latest_spread_pct, duration_seconds, is_active,
                   convergence_mode, converged_at, convergence_seconds
            FROM spread_events
            {where_clause}
            ORDER BY COALESCE(ended_at, last_seen_at) DESC
            LIMIT ?
            """,
            params,
        )
        rows = await cursor.fetchall()
        return [self._row_to_event(row) for row in rows]

    async def upsert_exchange_candles(self, candles: list[SpreadExchangeCandle]) -> None:
        if self._conn is None:
            return
        for candle in candles:
            await self._conn.execute(
                """
                INSERT INTO spread_exchange_candles (
                    exchange, symbol, resolution, bucket_start_ts,
                    open, high, low, close, volume, fetched_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(exchange, symbol, resolution, bucket_start_ts) DO UPDATE SET
                    open = excluded.open,
                    high = excluded.high,
                    low = excluded.low,
                    close = excluded.close,
                    volume = excluded.volume,
                    fetched_at = excluded.fetched_at,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (
                    candle.exchange,
                    candle.symbol,
                    candle.resolution,
                    candle.bucket_start_ts.isoformat(),
                    candle.open,
                    candle.high,
                    candle.low,
                    candle.close,
                    candle.volume,
                    candle.fetched_at.isoformat() if candle.fetched_at else None,
                ),
            )
        await self._conn.commit()

    async def get_exchange_candles(
        self,
        exchange: str,
        symbol: str,
        resolution: str,
        start_ts: datetime,
        end_ts: datetime,
    ) -> list[SpreadExchangeCandle]:
        if self._conn is None:
            return []
        cursor = await self._conn.execute(
            """
            SELECT exchange, symbol, resolution, bucket_start_ts, open, high, low, close, volume, fetched_at
            FROM spread_exchange_candles
            WHERE exchange = ? AND symbol = ? AND resolution = ?
              AND bucket_start_ts >= ? AND bucket_start_ts <= ?
            ORDER BY bucket_start_ts ASC
            """,
            (
                exchange,
                symbol,
                resolution,
                start_ts.isoformat(),
                end_ts.isoformat(),
            ),
        )
        rows = await cursor.fetchall()
        return [self._row_to_exchange_candle(row) for row in rows]

    async def get_exchange_candle_coverage(
        self,
        exchange: str,
        symbol: str,
        resolution: str,
        start_ts: datetime,
        end_ts: datetime,
    ) -> dict:
        if self._conn is None:
            return {
                "count": 0,
                "first_bucket_start_ts": None,
                "last_bucket_start_ts": None,
            }
        cursor = await self._conn.execute(
            """
            SELECT
                COUNT(*) AS count,
                MIN(bucket_start_ts) AS first_bucket_start_ts,
                MAX(bucket_start_ts) AS last_bucket_start_ts
            FROM spread_exchange_candles
            WHERE exchange = ? AND symbol = ? AND resolution = ?
              AND bucket_start_ts >= ? AND bucket_start_ts <= ?
            """,
            (
                exchange,
                symbol,
                resolution,
                start_ts.isoformat(),
                end_ts.isoformat(),
            ),
        )
        row = await cursor.fetchone()
        return {
            "count": row["count"],
            "first_bucket_start_ts": (
                datetime.fromisoformat(row["first_bucket_start_ts"])
                if row["first_bucket_start_ts"]
                else None
            ),
            "last_bucket_start_ts": (
                datetime.fromisoformat(row["last_bucket_start_ts"])
                if row["last_bucket_start_ts"]
                else None
            ),
        }

    async def upsert_trade_profile(self, profile: SpreadTradeProfile) -> None:
        if self._conn is None:
            return
        await self._conn.execute(
            """
            INSERT INTO spread_trade_profiles (
                canonical_symbol, preferred_direction, notional_usdt,
                open_threshold_pct, close_threshold_pct, max_hold_minutes,
                execution_status, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(canonical_symbol) DO UPDATE SET
                preferred_direction = excluded.preferred_direction,
                notional_usdt = excluded.notional_usdt,
                open_threshold_pct = excluded.open_threshold_pct,
                close_threshold_pct = excluded.close_threshold_pct,
                max_hold_minutes = excluded.max_hold_minutes,
                execution_status = excluded.execution_status,
                updated_at = CURRENT_TIMESTAMP
            """,
            (
                profile.canonical_symbol,
                profile.preferred_direction,
                profile.notional_usdt,
                profile.open_threshold_pct,
                profile.close_threshold_pct,
                profile.max_hold_minutes,
                profile.execution_status,
            ),
        )
        await self._conn.commit()

    async def get_trade_profile(self, canonical_symbol: str) -> SpreadTradeProfile | None:
        if self._conn is None:
            return None
        cursor = await self._conn.execute(
            """
            SELECT canonical_symbol, preferred_direction, notional_usdt,
                   open_threshold_pct, close_threshold_pct, max_hold_minutes,
                   execution_status
            FROM spread_trade_profiles
            WHERE canonical_symbol = ?
            """,
            (canonical_symbol,),
        )
        row = await cursor.fetchone()
        return self._row_to_trade_profile(row) if row else None

    async def set_threshold(self, value: float) -> None:
        await self._db.set_setting("spread_threshold_pct", str(float(value)))

    async def get_threshold(self, default: float = 0.6) -> float:
        value = await self._db.get_setting("spread_threshold_pct", str(default))
        return float(value)

    async def _load_position_legs(self, position_id: str) -> list[SpreadPositionLeg]:
        if self._conn is None:
            return []
        cursor = await self._conn.execute(
            """
            SELECT position_id, leg_role, exchange, symbol, side, leverage,
                   target_quantity, entry_limit_price, entry_order_id,
                   entry_filled_quantity, entry_average_price, close_order_id,
                   close_filled_quantity, close_average_price, realized_pnl,
                   total_fees, status
            FROM spread_position_legs
            WHERE position_id = ?
            ORDER BY CASE leg_role WHEN 'LONG' THEN 0 WHEN 'SHORT' THEN 1 ELSE 2 END, id ASC
            """,
            (position_id,),
        )
        rows = await cursor.fetchall()
        return [self._row_to_position_leg(row) for row in rows]

    async def upsert_spread_position(self, position: SpreadPosition) -> None:
        if self._conn is None:
            return
        await self._conn.execute(
            """
            INSERT INTO spread_positions (
                id, canonical_symbol, direction, status, opened_at, closed_at,
                entry_notional_usdt, entry_spread_pct, realized_pnl, total_fees, net_pnl, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(id) DO UPDATE SET
                canonical_symbol = excluded.canonical_symbol,
                direction = excluded.direction,
                status = excluded.status,
                opened_at = excluded.opened_at,
                closed_at = excluded.closed_at,
                entry_notional_usdt = excluded.entry_notional_usdt,
                entry_spread_pct = excluded.entry_spread_pct,
                realized_pnl = excluded.realized_pnl,
                total_fees = excluded.total_fees,
                net_pnl = excluded.net_pnl,
                updated_at = CURRENT_TIMESTAMP
            """,
            (
                position.id,
                position.canonical_symbol,
                position.direction,
                position.status,
                position.opened_at.isoformat(),
                position.closed_at.isoformat() if position.closed_at else None,
                position.entry_notional_usdt,
                position.entry_spread_pct,
                position.realized_pnl,
                position.total_fees,
                position.net_pnl,
            ),
        )
        await self._conn.execute(
            "DELETE FROM spread_position_legs WHERE position_id = ?",
            (position.id,),
        )
        for leg in position.legs:
            await self._conn.execute(
                """
                INSERT INTO spread_position_legs (
                    position_id, leg_role, exchange, symbol, side, leverage,
                    target_quantity, entry_limit_price, entry_order_id,
                    entry_filled_quantity, entry_average_price, close_order_id,
                    close_filled_quantity, close_average_price, realized_pnl,
                    total_fees, status, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                """,
                (
                    leg.position_id,
                    leg.leg_role,
                    leg.exchange,
                    leg.symbol,
                    leg.side,
                    leg.leverage,
                    leg.target_quantity,
                    leg.entry_limit_price,
                    leg.entry_order_id,
                    leg.entry_filled_quantity,
                    leg.entry_average_price,
                    leg.close_order_id,
                    leg.close_filled_quantity,
                    leg.close_average_price,
                    leg.realized_pnl,
                    leg.total_fees,
                    leg.status,
                ),
            )
        await self._conn.commit()

    async def get_spread_position(self, position_id: str) -> SpreadPosition | None:
        if self._conn is None:
            return None
        cursor = await self._conn.execute(
            """
            SELECT id, canonical_symbol, direction, status, opened_at, closed_at,
                   entry_notional_usdt, entry_spread_pct, realized_pnl, total_fees, net_pnl
            FROM spread_positions
            WHERE id = ?
            """,
            (position_id,),
        )
        row = await cursor.fetchone()
        if row is None:
            return None
        legs = await self._load_position_legs(position_id)
        return self._row_to_position(row, legs)

    async def get_active_spread_positions(self) -> list[SpreadPosition]:
        if self._conn is None:
            return []
        cursor = await self._conn.execute(
            """
            SELECT id, canonical_symbol, direction, status, opened_at, closed_at,
                   entry_notional_usdt, entry_spread_pct, realized_pnl, total_fees, net_pnl
            FROM spread_positions
            WHERE status NOT IN ('CLOSED', 'ERROR')
            ORDER BY opened_at DESC
            """
        )
        rows = await cursor.fetchall()
        positions = []
        for row in rows:
            legs = await self._load_position_legs(row["id"])
            positions.append(self._row_to_position(row, legs))
        return positions

    async def get_spread_position_history(self, limit: int = 50) -> list[SpreadPosition]:
        if self._conn is None:
            return []
        cursor = await self._conn.execute(
            """
            SELECT id, canonical_symbol, direction, status, opened_at, closed_at,
                   entry_notional_usdt, entry_spread_pct, realized_pnl, total_fees, net_pnl
            FROM spread_positions
            WHERE status IN ('CLOSED', 'ERROR')
            ORDER BY closed_at DESC, opened_at DESC
            LIMIT ?
            """,
            (limit,),
        )
        rows = await cursor.fetchall()
        positions = []
        for row in rows:
            legs = await self._load_position_legs(row["id"])
            positions.append(self._row_to_position(row, legs))
        return positions
