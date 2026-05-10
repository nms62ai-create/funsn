from dataclasses import dataclass, field
from typing import Any


@dataclass
class AppContext:
    db: Any = None
    auth: Any = None
    funding_monitor: Any = None
    task_manager: Any = None
    spread_monitor: Any = None
    spread_warm_pool: Any = None
    spread_chart_service: Any = None
    spread_live_bridge: Any = None
    spread_execution_service: Any = None
    notifier: Any = None
    exchanges: dict[str, Any] = field(default_factory=dict)
