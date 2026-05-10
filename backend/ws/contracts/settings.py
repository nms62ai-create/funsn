def build_api_keys_saved_payload(exchange_name: str) -> dict:
    return {"exchange": exchange_name}


def build_api_keys_deleted_payload(exchange_name: str) -> dict:
    return {"exchange": exchange_name}


def build_exchange_status_payload(connections, api_keys) -> dict:
    return {
        "connections": connections,
        "api_keys": api_keys,
    }


def build_telegram_saved_payload(enabled: bool) -> dict:
    return {"enabled": enabled}


def build_telegram_test_payload(success: bool) -> dict:
    return {"success": success}


def build_settings_payload(telegram_configured: bool, telegram_alert_minutes: str) -> dict:
    return {
        "telegram_configured": telegram_configured,
        "telegram_alert_minutes": telegram_alert_minutes,
    }


def build_password_changed_payload(success: bool) -> dict:
    return {"success": success}


def build_connection_status_payload(exchanges) -> dict:
    return {"exchanges": exchanges}
