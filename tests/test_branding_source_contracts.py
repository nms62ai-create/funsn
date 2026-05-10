from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_backend_startup_banner_uses_sniper_v4_name():
    source = (ROOT / "backend" / "main.py").read_text(encoding="utf-8")

    assert 'logger.info("  sniper-v4 starting...")' in source


def test_frontend_index_exposes_sniper_v4_title_logo_and_favicon():
    html = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")

    assert "<title>sniper-v4 Terminal</title>" in html
    assert 'rel="icon"' in html
    assert '/assets/sniper-v4-favicon.svg' in html
    assert "SNIPER V4" in html


def test_frontend_favicon_asset_exists_and_uses_svg():
    favicon = ROOT / "frontend" / "assets" / "sniper-v4-favicon.svg"

    assert favicon.exists()
    assert "<svg" in favicon.read_text(encoding="utf-8")
