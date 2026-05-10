def build_spread_overview_payload(
    *,
    qualified_items: list[dict],
    live_items: list[dict],
    threshold_pct: float,
    scanner_started: bool,
    live_ws: dict,
) -> dict:
    return {
        "items": qualified_items,
        "qualified_items": qualified_items,
        "live_items": live_items,
        "threshold_pct": threshold_pct,
        "scanner_started": scanner_started,
        "live_ws": live_ws,
    }
