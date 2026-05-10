"""Convenience startup script."""

import sys
from pathlib import Path

# Ensure backend is in path
backend_dir = Path(__file__).resolve().parent / "backend"
sys.path.insert(0, str(backend_dir))

from aiohttp import web
import config
from main import create_app

if __name__ == "__main__":
    app = create_app()
    print(f"\nFunding Sniper starting on http://{config.HOST}:{config.PORT}\n")
    web.run_app(app, host=config.HOST, port=config.PORT, print=None)
