def build_history_payload(trades: list[dict], total: int) -> dict:
    return {
        "trades": trades,
        "total": total,
    }


def build_logs_payload(logs: list[dict]) -> dict:
    return {
        "logs": logs,
    }
