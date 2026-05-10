from types import SimpleNamespace

from core.spread_warm_pool import SpreadWarmPool


def test_warm_pool_tracks_top_candidates_by_abs_spread():
    pool = SpreadWarmPool(max_symbols=3)

    pool.update_candidates([
        {"canonical_symbol": "BTCUSDT", "display_abs_spread_pct": 2.4},
        {"canonical_symbol": "ETHUSDT", "display_abs_spread_pct": 1.8},
        {"canonical_symbol": "SOLUSDT", "display_abs_spread_pct": 1.2},
        {"canonical_symbol": "XRPUSDT", "display_abs_spread_pct": 0.7},
    ])

    assert pool.symbols == ["BTCUSDT", "ETHUSDT", "SOLUSDT"]


def test_warm_pool_keeps_selected_symbol_pinned():
    pool = SpreadWarmPool(max_symbols=3)

    pool.set_selected_symbol("XRPUSDT")
    pool.update_candidates([
        {"canonical_symbol": "BTCUSDT", "display_abs_spread_pct": 2.4},
        {"canonical_symbol": "ETHUSDT", "display_abs_spread_pct": 1.8},
        {"canonical_symbol": "SOLUSDT", "display_abs_spread_pct": 1.2},
        {"canonical_symbol": "XRPUSDT", "display_abs_spread_pct": 0.7},
    ])

    assert "XRPUSDT" in pool.symbols
    assert len(pool.symbols) == 3


def test_warm_pool_returns_seed_snapshot_for_tracked_symbol():
    pool = SpreadWarmPool(max_symbols=2)
    snapshot = SimpleNamespace(canonical_symbol="BTCUSDT", binance_bid=10.0, bybit_bid=10.2)

    pool.update_candidates(
        [{"canonical_symbol": "BTCUSDT", "display_abs_spread_pct": 2.4}],
        snapshot_getter=lambda canonical_symbol: snapshot if canonical_symbol == "BTCUSDT" else None,
    )

    assert pool.get_seed_snapshot("BTCUSDT") is snapshot
