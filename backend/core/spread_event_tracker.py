"""Threshold persistence tracking for spread events."""

from dataclasses import replace
from datetime import datetime

from storage.spread_models import SpreadSignalState


class SpreadEventTracker:
    def __init__(self):
        self._active: dict[tuple[str, str, str], SpreadSignalState] = {}

    @staticmethod
    def _copy(state: SpreadSignalState | None) -> SpreadSignalState | None:
        return replace(state) if state is not None else None

    def update(
        self,
        key: tuple[str, str, str],
        spread_pct: float,
        threshold_pct: float,
        observed_at: datetime,
    ) -> SpreadSignalState | None:
        current = self._active.get(key)
        canonical_symbol, spread_type, direction = key

        if spread_pct >= threshold_pct:
            if current is None:
                current = SpreadSignalState(
                    canonical_symbol=canonical_symbol,
                    spread_type=spread_type,
                    direction=direction,
                    threshold_pct=threshold_pct,
                    started_at=observed_at,
                    last_seen_at=observed_at,
                    latest_spread_pct=spread_pct,
                    peak_spread_pct=spread_pct,
                    duration_seconds=0,
                    is_active=True,
                )
                self._active[key] = current
                return self._copy(current)

            current.last_seen_at = observed_at
            current.latest_spread_pct = spread_pct
            current.peak_spread_pct = max(current.peak_spread_pct or spread_pct, spread_pct)
            current.duration_seconds = max(
                0,
                int((observed_at - current.started_at).total_seconds()),
            )
            current.is_active = True
            if current.qualified_at is None and current.duration_seconds >= 60:
                current.qualified_at = observed_at
            return self._copy(current)

        if current is None:
            return None

        current.last_seen_at = observed_at
        current.latest_spread_pct = spread_pct
        current.duration_seconds = max(
            0,
            int((observed_at - current.started_at).total_seconds()),
        )
        current.ended_at = observed_at
        current.is_active = False
        self._active.pop(key, None)
        return self._copy(current)

    def get_active_events(self) -> list[SpreadSignalState]:
        return [
            replace(event) for event in self._active.values()
            if event.is_active and event.qualified_at is not None
        ]

    def get_active_event(self, key: tuple[str, str, str]) -> SpreadSignalState | None:
        event = self._active.get(key)
        if event is None:
            return None
        return replace(event)
