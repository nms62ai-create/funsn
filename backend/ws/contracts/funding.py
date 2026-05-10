def build_funding_update_payload(rates: list[dict], threshold: float) -> dict:
    return {
        "rates": rates,
        "threshold": threshold,
    }
