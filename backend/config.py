"""Application configuration."""

import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

# Paths
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(exist_ok=True)

# Server
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "8080"))

# Database
DB_PATH = DATA_DIR / "sniper.db"

# Security
MASTER_KEY_PATH = DATA_DIR / "master.key"
JWT_SECRET_DEFAULT = "change-me-in-production-please-32b"
JWT_SECRET = os.getenv("JWT_SECRET", JWT_SECRET_DEFAULT)
JWT_ALGORITHM = "HS256"
JWT_EXPIRATION_HOURS = 24
ADMIN_USERNAME = os.getenv("ADMIN_USERNAME", "admin")
INITIAL_ADMIN_PASSWORD = os.getenv("INITIAL_ADMIN_PASSWORD", "")
DEFAULT_ADMIN_PASSWORD = "admin"

# Trading defaults
DEFAULT_FUNDING_THRESHOLD = -0.004  # -0.4%
WARMUP_SECONDS = 20
ORDER_TIMEOUT_SECONDS = float(os.getenv("ORDER_TIMEOUT_SECONDS", "3.0"))
FUNDING_POLL_INTERVAL = int(os.getenv("FUNDING_POLL_INTERVAL", "60"))  # seconds
BINANCE_RECV_WINDOW_MS = int(os.getenv("BINANCE_RECV_WINDOW_MS", "10000"))
AGGRESSIVE_ENTRY_MODE = os.getenv("AGGRESSIVE_ENTRY_MODE", "stale_v2").strip().lower()

# Spread scanner defaults
DEFAULT_SPREAD_THRESHOLD_PCT = float(os.getenv("DEFAULT_SPREAD_THRESHOLD_PCT", "0.6"))
SPREAD_MONITOR_INTERVAL_SECONDS = float(os.getenv("SPREAD_MONITOR_INTERVAL_SECONDS", "2.0"))
SPREAD_UI_REFRESH_SECONDS = float(os.getenv("SPREAD_UI_REFRESH_SECONDS", "5.0"))
SPREAD_NEAR_ZERO_CONVERGENCE_PCT = float(os.getenv("SPREAD_NEAR_ZERO_CONVERGENCE_PCT", "0.10"))
SPREAD_LIVE_THROTTLE_MS = int(os.getenv("SPREAD_LIVE_THROTTLE_MS", "75"))
SPREAD_WARM_POOL_MAX_SYMBOLS = int(os.getenv("SPREAD_WARM_POOL_MAX_SYMBOLS", "5"))
SPREAD_EXECUTION_REFRESH_SECONDS = float(os.getenv("SPREAD_EXECUTION_REFRESH_SECONDS", "1.0"))

# T0 timing quality defaults
T0_CLOCK_SYNC_SAMPLES = int(os.getenv("T0_CLOCK_SYNC_SAMPLES", "5"))
T0_CLOCK_SYNC_SAMPLE_SPACING_MS = int(os.getenv("T0_CLOCK_SYNC_SAMPLE_SPACING_MS", "50"))
T0_MAX_SYNC_RTT_MS = int(os.getenv("T0_MAX_SYNC_RTT_MS", "250"))
T0_MAX_CLOCK_UNCERTAINTY_MS = int(os.getenv("T0_MAX_CLOCK_UNCERTAINTY_MS", "80"))
T0_EARLY_ENTRY_SAFETY_MARGIN_MS = int(os.getenv("T0_EARLY_ENTRY_SAFETY_MARGIN_MS", "25"))

# Telegram
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
