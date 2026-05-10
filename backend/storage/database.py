"""Async SQLite database operations."""

import aiosqlite
from datetime import datetime
from pathlib import Path
from typing import Optional
from .models import TradeRecord, LogEntry, FundingEventObservation
from .crypto import KeyVault

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS api_keys (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    exchange TEXT UNIQUE NOT NULL,
    public_key_enc BLOB NOT NULL,
    secret_key_enc BLOB NOT NULL,
    is_active INTEGER DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL DEFAULT 'SELL',
    entry_price REAL,
    close_price REAL,
    quantity REAL NOT NULL,
    funding_rate REAL NOT NULL,
    strategy TEXT NOT NULL DEFAULT 'A',
    leverage INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'FAILED',
    pnl REAL,
    fee REAL DEFAULT 0,
    funding_paid REAL DEFAULT 0,
    note TEXT,
    t0_time TIMESTAMP NOT NULL,
    executed_at TIMESTAMP,
    duration_ms INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    trade_id INTEGER REFERENCES trades(id),
    level TEXT NOT NULL DEFAULT 'INFO',
    message TEXT NOT NULL,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS funding_event_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    exchange TEXT NOT NULL DEFAULT 'binance',
    symbol TEXT NOT NULL,
    t0_time TIMESTAMP NOT NULL,
    funding_rate REAL NOT NULL,
    reference_price REAL,
    low_5s REAL,
    low_15s REAL,
    low_30s REAL,
    low_60s REAL,
    low_5s_ms INTEGER,
    low_15s_ms INTEGER,
    low_30s_ms INTEGER,
    low_60s_ms INTEGER,
    drop_5s_pct REAL,
    drop_15s_pct REAL,
    drop_30s_pct REAL,
    drop_60s_pct REAL,
    drop_5s_multiple REAL,
    drop_15s_multiple REAL,
    drop_30s_multiple REAL,
    drop_60s_multiple REAL,
    rebound_5s_high REAL,
    rebound_15s_high REAL,
    rebound_30s_high REAL,
    rebound_60s_high REAL,
    rebound_5s_ms INTEGER,
    rebound_15s_ms INTEGER,
    rebound_30s_ms INTEGER,
    rebound_60s_ms INTEGER,
    rebound_5s_pct REAL,
    rebound_15s_pct REAL,
    rebound_30s_pct REAL,
    rebound_60s_pct REAL,
    rebound_5s_ratio REAL,
    rebound_15s_ratio REAL,
    rebound_30s_ratio REAL,
    rebound_60s_ratio REAL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS spread_symbol_map (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_symbol TEXT NOT NULL UNIQUE,
    base_asset TEXT NOT NULL,
    quote_asset TEXT NOT NULL,
    contract_type TEXT NOT NULL,
    binance_symbol TEXT,
    bybit_symbol TEXT,
    okx_symbol TEXT,
    mexc_symbol TEXT,
    bitget_symbol TEXT,
    bingx_symbol TEXT,
    is_active INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS spread_candles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_symbol TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    bucket_start_ts TEXT NOT NULL,
    binance_last_open REAL,
    binance_last_high REAL,
    binance_last_low REAL,
    binance_last_close REAL,
    bybit_last_open REAL,
    bybit_last_high REAL,
    bybit_last_low REAL,
    bybit_last_close REAL,
    raw_spread_pct_open REAL,
    raw_spread_pct_high REAL,
    raw_spread_pct_low REAL,
    raw_spread_pct_close REAL,
    raw_spread_abs_open REAL,
    raw_spread_abs_high REAL,
    raw_spread_abs_low REAL,
    raw_spread_abs_close REAL,
    exec_lb_sb_pct_open REAL,
    exec_lb_sb_pct_high REAL,
    exec_lb_sb_pct_low REAL,
    exec_lb_sb_pct_close REAL,
    exec_lby_sbn_pct_open REAL,
    exec_lby_sbn_pct_high REAL,
    exec_lby_sbn_pct_low REAL,
    exec_lby_sbn_pct_close REAL,
    binance_bid_close REAL,
    binance_ask_close REAL,
    bybit_bid_close REAL,
    bybit_ask_close REAL,
    binance_funding_close REAL,
    bybit_funding_close REAL,
    sample_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(canonical_symbol, timeframe, bucket_start_ts)
);

CREATE TABLE IF NOT EXISTS spread_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_symbol TEXT NOT NULL,
    spread_type TEXT NOT NULL,
    direction TEXT NOT NULL,
    threshold_pct REAL NOT NULL,
    started_at TEXT NOT NULL,
    qualified_at TEXT,
    last_seen_at TEXT NOT NULL,
    ended_at TEXT,
    peak_spread_pct REAL,
    latest_spread_pct REAL,
    duration_seconds INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1,
    convergence_mode TEXT,
    converged_at TEXT,
    convergence_seconds INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS spread_trade_profiles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_symbol TEXT NOT NULL UNIQUE,
    preferred_direction TEXT NOT NULL,
    notional_usdt REAL NOT NULL,
    open_threshold_pct REAL NOT NULL,
    close_threshold_pct REAL NOT NULL,
    max_hold_minutes INTEGER NOT NULL,
    execution_status TEXT NOT NULL DEFAULT 'STUB',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS spread_exchange_candles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    resolution TEXT NOT NULL,
    bucket_start_ts TEXT NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume REAL,
    fetched_at TEXT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(exchange, symbol, resolution, bucket_start_ts)
);

CREATE TABLE IF NOT EXISTS spread_positions (
    id TEXT PRIMARY KEY,
    canonical_symbol TEXT NOT NULL,
    direction TEXT NOT NULL,
    status TEXT NOT NULL,
    opened_at TEXT NOT NULL,
    closed_at TEXT,
    entry_notional_usdt REAL NOT NULL DEFAULT 0,
    entry_spread_pct REAL,
    realized_pnl REAL NOT NULL DEFAULT 0,
    total_fees REAL NOT NULL DEFAULT 0,
    net_pnl REAL NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS spread_position_legs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    position_id TEXT NOT NULL,
    leg_role TEXT NOT NULL,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    leverage INTEGER NOT NULL DEFAULT 1,
    target_quantity REAL NOT NULL DEFAULT 0,
    entry_limit_price REAL,
    entry_order_id TEXT,
    entry_filled_quantity REAL NOT NULL DEFAULT 0,
    entry_average_price REAL,
    close_order_id TEXT,
    close_filled_quantity REAL NOT NULL DEFAULT 0,
    close_average_price REAL,
    realized_pnl REAL NOT NULL DEFAULT 0,
    total_fees REAL NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY(position_id) REFERENCES spread_positions(id)
);
"""


class Database:
    """Async SQLite database manager."""

    def __init__(self, db_path: Path, vault: KeyVault):
        self._db_path = db_path
        self._vault = vault
        self._db: Optional[aiosqlite.Connection] = None

    async def connect(self):
        """Open database connection and initialize schema."""
        self._db = await aiosqlite.connect(str(self._db_path))
        self._db.row_factory = aiosqlite.Row
        await self._db.executescript(SCHEMA)
        try:
            await self._db.execute("ALTER TABLE trades ADD COLUMN fee REAL DEFAULT 0")
        except Exception:
            pass
        try:
            await self._db.execute("ALTER TABLE trades ADD COLUMN funding_paid REAL DEFAULT 0")
        except Exception:
            pass
        try:
            await self._db.execute("ALTER TABLE trades ADD COLUMN note TEXT")
        except Exception:
            pass
        observation_columns = {
            "exchange": "TEXT NOT NULL DEFAULT 'binance'",
            "low_5s_ms": "INTEGER",
            "low_15s_ms": "INTEGER",
            "low_30s_ms": "INTEGER",
            "low_60s_ms": "INTEGER",
            "drop_5s_pct": "REAL",
            "drop_15s_pct": "REAL",
            "drop_30s_pct": "REAL",
            "drop_60s_pct": "REAL",
            "drop_5s_multiple": "REAL",
            "drop_15s_multiple": "REAL",
            "drop_30s_multiple": "REAL",
            "drop_60s_multiple": "REAL",
            "rebound_5s_high": "REAL",
            "rebound_15s_high": "REAL",
            "rebound_30s_high": "REAL",
            "rebound_60s_high": "REAL",
            "rebound_5s_ms": "INTEGER",
            "rebound_15s_ms": "INTEGER",
            "rebound_30s_ms": "INTEGER",
            "rebound_60s_ms": "INTEGER",
            "rebound_5s_pct": "REAL",
            "rebound_15s_pct": "REAL",
            "rebound_30s_pct": "REAL",
            "rebound_60s_pct": "REAL",
            "rebound_5s_ratio": "REAL",
            "rebound_15s_ratio": "REAL",
            "rebound_30s_ratio": "REAL",
            "rebound_60s_ratio": "REAL",
        }
        for column, column_type in observation_columns.items():
            try:
                await self._db.execute(
                    f"ALTER TABLE funding_event_observations ADD COLUMN {column} {column_type}"
                )
            except Exception:
                pass
        await self._db.commit()

    async def close(self):
        """Close database connection."""
        if self._db:
            await self._db.close()

    # ─── Users ───────────────────────────────────────────────

    async def create_user(self, username: str, password_hash: str) -> int:
        """Create a new user, returns user id."""
        cursor = await self._db.execute(
            "INSERT INTO users (username, password_hash) VALUES (?, ?)",
            (username, password_hash),
        )
        await self._db.commit()
        return cursor.lastrowid

    async def get_user(self, username: str) -> Optional[dict]:
        """Get user by username."""
        cursor = await self._db.execute(
            "SELECT id, username, password_hash FROM users WHERE username = ?",
            (username,),
        )
        row = await cursor.fetchone()
        if row:
            return {"id": row["id"], "username": row["username"],
                    "password_hash": row["password_hash"]}
        return None

    async def get_user_count(self) -> int:
        """Get total number of users."""
        cursor = await self._db.execute("SELECT COUNT(*) as cnt FROM users")
        row = await cursor.fetchone()
        return row["cnt"]

    async def update_password(self, username: str, password_hash: str):
        """Update user password."""
        await self._db.execute(
            "UPDATE users SET password_hash = ? WHERE username = ?",
            (password_hash, username),
        )
        await self._db.commit()

    # ─── API Keys ────────────────────────────────────────────

    async def save_api_keys(self, exchange: str, public_key: str, secret_key: str):
        """Save encrypted API keys for an exchange (upsert)."""
        pub_enc = self._vault.encrypt(public_key)
        sec_enc = self._vault.encrypt(secret_key)
        await self._db.execute(
            """INSERT INTO api_keys (exchange, public_key_enc, secret_key_enc)
               VALUES (?, ?, ?)
               ON CONFLICT(exchange)
               DO UPDATE SET public_key_enc = excluded.public_key_enc,
                             secret_key_enc = excluded.secret_key_enc,
                             is_active = 1""",
            (exchange, pub_enc, sec_enc),
        )
        await self._db.commit()

    async def get_api_keys(self, exchange: str) -> Optional[dict]:
        """Get decrypted API keys for an exchange."""
        cursor = await self._db.execute(
            "SELECT public_key_enc, secret_key_enc, is_active FROM api_keys WHERE exchange = ?",
            (exchange,),
        )
        row = await cursor.fetchone()
        if row and row["is_active"]:
            return {
                "public_key": self._vault.decrypt(row["public_key_enc"]),
                "secret_key": self._vault.decrypt(row["secret_key_enc"]),
            }
        return None

    async def get_all_exchanges_status(self) -> list[dict]:
        """Get list of exchanges with key status (without actual keys)."""
        cursor = await self._db.execute(
            "SELECT exchange, is_active, created_at FROM api_keys"
        )
        rows = await cursor.fetchall()
        return [
            {"exchange": r["exchange"], "is_active": bool(r["is_active"]),
             "created_at": r["created_at"]}
            for r in rows
        ]

    async def delete_api_keys(self, exchange: str):
        """Remove API keys for an exchange."""
        await self._db.execute("DELETE FROM api_keys WHERE exchange = ?", (exchange,))
        await self._db.commit()

    # ─── Trades ──────────────────────────────────────────────

    async def save_trade(self, trade: TradeRecord) -> int:
        """Save a trade record, returns trade id."""
        cursor = await self._db.execute(
            """INSERT INTO trades
               (exchange, symbol, side, entry_price, close_price,
                quantity, funding_rate, strategy, leverage, status,
                pnl, fee, funding_paid, note, t0_time, executed_at, duration_ms)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (trade.exchange, trade.symbol, trade.side,
             trade.entry_price, trade.close_price,
             trade.quantity, trade.funding_rate, trade.strategy,
             trade.leverage, trade.status, trade.pnl,
             trade.fee, trade.funding_paid, trade.note,
             trade.t0_time, trade.executed_at, trade.duration_ms),
        )
        await self._db.commit()
        return cursor.lastrowid

    async def get_trades(self, limit: int = 100, offset: int = 0) -> list[dict]:
        """Get trade history, newest first."""
        cursor = await self._db.execute(
            """SELECT * FROM trades ORDER BY created_at DESC LIMIT ? OFFSET ?""",
            (limit, offset),
        )
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    async def get_trade_by_id(self, trade_id: int) -> Optional[dict]:
        """Get a specific trade by ID."""
        cursor = await self._db.execute(
            "SELECT * FROM trades WHERE id = ?",
            (trade_id,),
        )
        row = await cursor.fetchone()
        return dict(row) if row else None

    async def get_trade_count(self) -> int:
        """Get total number of trades."""
        cursor = await self._db.execute("SELECT COUNT(*) as cnt FROM trades")
        row = await cursor.fetchone()
        return row["cnt"]

    # ─── Logs ────────────────────────────────────────────────

    async def save_log(self, entry: LogEntry) -> int:
        """Save a log entry, returns log id."""
        cursor = await self._db.execute(
            "INSERT INTO logs (trade_id, level, message) VALUES (?, ?, ?)",
            (entry.trade_id, entry.level, entry.message),
        )
        await self._db.commit()
        return cursor.lastrowid

    async def get_logs(self, trade_id: Optional[int] = None,
                       limit: int = 200) -> list[dict]:
        """Get log entries, optionally filtered by trade_id."""
        if trade_id is not None:
            cursor = await self._db.execute(
                "SELECT * FROM logs WHERE trade_id = ? ORDER BY timestamp DESC LIMIT ?",
                (trade_id, limit),
            )
        else:
            cursor = await self._db.execute(
                "SELECT * FROM logs ORDER BY timestamp DESC LIMIT ?",
                (limit,),
            )
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    # ─── Settings ────────────────────────────────────────────

    async def set_setting(self, key: str, value: str):
        """Save or update a setting."""
        await self._db.execute(
            """INSERT INTO settings (key, value) VALUES (?, ?)
               ON CONFLICT(key) DO UPDATE SET value = excluded.value""",
            (key, value),
        )
        await self._db.commit()

    async def get_setting(self, key: str, default: str = "") -> str:
        """Get a setting value."""
        cursor = await self._db.execute(
            "SELECT value FROM settings WHERE key = ?", (key,)
        )
        row = await cursor.fetchone()
        return row["value"] if row else default

    # ─── Observations ────────────────────────────────────────

    async def save_observation(self, obs: FundingEventObservation) -> int:
        cursor = await self._db.execute(
            """INSERT INTO funding_event_observations
               (exchange, symbol, t0_time, funding_rate, reference_price,
                low_5s, low_15s, low_30s, low_60s,
                low_5s_ms, low_15s_ms, low_30s_ms, low_60s_ms,
                drop_5s_pct, drop_15s_pct, drop_30s_pct, drop_60s_pct,
                drop_5s_multiple, drop_15s_multiple, drop_30s_multiple, drop_60s_multiple,
                rebound_5s_high, rebound_15s_high, rebound_30s_high, rebound_60s_high,
                rebound_5s_ms, rebound_15s_ms, rebound_30s_ms, rebound_60s_ms,
                rebound_5s_pct, rebound_15s_pct, rebound_30s_pct, rebound_60s_pct,
                rebound_5s_ratio, rebound_15s_ratio, rebound_30s_ratio, rebound_60s_ratio,
                created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                obs.exchange,
                obs.symbol,
                obs.t0_time.isoformat() if obs.t0_time else None,
                obs.funding_rate,
                obs.reference_price,
                obs.low_5s,
                obs.low_15s,
                obs.low_30s,
                obs.low_60s,
                obs.low_5s_ms,
                obs.low_15s_ms,
                obs.low_30s_ms,
                obs.low_60s_ms,
                obs.drop_5s_pct,
                obs.drop_15s_pct,
                obs.drop_30s_pct,
                obs.drop_60s_pct,
                obs.drop_5s_multiple,
                obs.drop_15s_multiple,
                obs.drop_30s_multiple,
                obs.drop_60s_multiple,
                obs.rebound_5s_high,
                obs.rebound_15s_high,
                obs.rebound_30s_high,
                obs.rebound_60s_high,
                obs.rebound_5s_ms,
                obs.rebound_15s_ms,
                obs.rebound_30s_ms,
                obs.rebound_60s_ms,
                obs.rebound_5s_pct,
                obs.rebound_15s_pct,
                obs.rebound_30s_pct,
                obs.rebound_60s_pct,
                obs.rebound_5s_ratio,
                obs.rebound_15s_ratio,
                obs.rebound_30s_ratio,
                obs.rebound_60s_ratio,
                obs.created_at.isoformat() if obs.created_at else None,
            )
        )
        await self._db.commit()
        return cursor.lastrowid

    async def get_observations_for_symbol(self, symbol: str, limit: int = 50) -> list[FundingEventObservation]:
        cursor = await self._db.execute(
            """SELECT * FROM funding_event_observations
               WHERE symbol = ?
               ORDER BY t0_time DESC
               LIMIT ?""",
            (symbol, limit)
        )
        rows = await cursor.fetchall()
        def parse_dt(s):
            if not s:
                return None
            try:
                return datetime.fromisoformat(str(s).replace('Z', '+00:00'))
            except ValueError:
                return None
        
        return [
            FundingEventObservation(
                id=r["id"],
                exchange=r["exchange"],
                symbol=r["symbol"],
                t0_time=parse_dt(r["t0_time"]),
                funding_rate=r["funding_rate"],
                reference_price=r["reference_price"],
                low_5s=r["low_5s"],
                low_15s=r["low_15s"],
                low_30s=r["low_30s"],
                low_60s=r["low_60s"],
                low_5s_ms=r["low_5s_ms"],
                low_15s_ms=r["low_15s_ms"],
                low_30s_ms=r["low_30s_ms"],
                low_60s_ms=r["low_60s_ms"],
                drop_5s_pct=r["drop_5s_pct"],
                drop_15s_pct=r["drop_15s_pct"],
                drop_30s_pct=r["drop_30s_pct"],
                drop_60s_pct=r["drop_60s_pct"],
                drop_5s_multiple=r["drop_5s_multiple"],
                drop_15s_multiple=r["drop_15s_multiple"],
                drop_30s_multiple=r["drop_30s_multiple"],
                drop_60s_multiple=r["drop_60s_multiple"],
                rebound_5s_high=r["rebound_5s_high"],
                rebound_15s_high=r["rebound_15s_high"],
                rebound_30s_high=r["rebound_30s_high"],
                rebound_60s_high=r["rebound_60s_high"],
                rebound_5s_ms=r["rebound_5s_ms"],
                rebound_15s_ms=r["rebound_15s_ms"],
                rebound_30s_ms=r["rebound_30s_ms"],
                rebound_60s_ms=r["rebound_60s_ms"],
                rebound_5s_pct=r["rebound_5s_pct"],
                rebound_15s_pct=r["rebound_15s_pct"],
                rebound_30s_pct=r["rebound_30s_pct"],
                rebound_60s_pct=r["rebound_60s_pct"],
                rebound_5s_ratio=r["rebound_5s_ratio"],
                rebound_15s_ratio=r["rebound_15s_ratio"],
                rebound_30s_ratio=r["rebound_30s_ratio"],
                rebound_60s_ratio=r["rebound_60s_ratio"],
                created_at=parse_dt(r["created_at"])
            ) for r in rows
        ]

    async def get_recent_observations(
        self,
        start_time: datetime,
        end_time: datetime,
        limit: int = 200,
    ) -> list[FundingEventObservation]:
        cursor = await self._db.execute(
            """SELECT * FROM funding_event_observations
               WHERE t0_time >= ? AND t0_time <= ?
               ORDER BY t0_time DESC
               LIMIT ?""",
            (start_time.isoformat(), end_time.isoformat(), limit),
        )
        rows = await cursor.fetchall()

        def parse_dt(s):
            if not s:
                return None
            try:
                return datetime.fromisoformat(str(s).replace('Z', '+00:00'))
            except ValueError:
                return None

        return [
            FundingEventObservation(
                id=r["id"],
                exchange=r["exchange"],
                symbol=r["symbol"],
                t0_time=parse_dt(r["t0_time"]),
                funding_rate=r["funding_rate"],
                reference_price=r["reference_price"],
                low_5s=r["low_5s"],
                low_15s=r["low_15s"],
                low_30s=r["low_30s"],
                low_60s=r["low_60s"],
                low_5s_ms=r["low_5s_ms"],
                low_15s_ms=r["low_15s_ms"],
                low_30s_ms=r["low_30s_ms"],
                low_60s_ms=r["low_60s_ms"],
                drop_5s_pct=r["drop_5s_pct"],
                drop_15s_pct=r["drop_15s_pct"],
                drop_30s_pct=r["drop_30s_pct"],
                drop_60s_pct=r["drop_60s_pct"],
                drop_5s_multiple=r["drop_5s_multiple"],
                drop_15s_multiple=r["drop_15s_multiple"],
                drop_30s_multiple=r["drop_30s_multiple"],
                drop_60s_multiple=r["drop_60s_multiple"],
                rebound_5s_high=r["rebound_5s_high"],
                rebound_15s_high=r["rebound_15s_high"],
                rebound_30s_high=r["rebound_30s_high"],
                rebound_60s_high=r["rebound_60s_high"],
                rebound_5s_ms=r["rebound_5s_ms"],
                rebound_15s_ms=r["rebound_15s_ms"],
                rebound_30s_ms=r["rebound_30s_ms"],
                rebound_60s_ms=r["rebound_60s_ms"],
                rebound_5s_pct=r["rebound_5s_pct"],
                rebound_15s_pct=r["rebound_15s_pct"],
                rebound_30s_pct=r["rebound_30s_pct"],
                rebound_60s_pct=r["rebound_60s_pct"],
                rebound_5s_ratio=r["rebound_5s_ratio"],
                rebound_15s_ratio=r["rebound_15s_ratio"],
                rebound_30s_ratio=r["rebound_30s_ratio"],
                rebound_60s_ratio=r["rebound_60s_ratio"],
                created_at=parse_dt(r["created_at"]),
            )
            for r in rows
        ]
