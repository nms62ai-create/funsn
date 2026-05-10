def build_spread_position_payload(position: dict) -> dict:
    return dict(position or {})


def build_active_spread_positions_payload(items: list[dict]) -> dict:
    return {"items": list(items or [])}


def build_spread_position_history_payload(items: list[dict]) -> dict:
    return {"items": list(items or [])}
