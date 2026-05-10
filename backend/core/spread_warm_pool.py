"""Warm shortlist manager for selected-symbol spread handoff."""

from __future__ import annotations

from typing import Any, Callable


class SpreadWarmPool:
    def __init__(self, max_symbols: int = 5):
        self.max_symbols = max(1, int(max_symbols))
        self._selected_symbol: str | None = None
        self._symbols: list[str] = []
        self._seed_snapshots: dict[str, Any] = {}

    @property
    def symbols(self) -> list[str]:
        return list(self._symbols)

    def set_selected_symbol(self, canonical_symbol: str | None) -> None:
        symbol = self._normalize_symbol(canonical_symbol)
        self._selected_symbol = symbol
        if symbol and symbol not in self._symbols:
            self._symbols = [symbol, *self._symbols][:self.max_symbols]

    def update_candidates(
        self,
        candidates: list[dict] | None,
        *,
        snapshot_getter: Callable[[str], Any] | None = None,
    ) -> list[str]:
        ranked = []
        for item in candidates or []:
            symbol = self._normalize_symbol(item.get("canonical_symbol") if isinstance(item, dict) else None)
            if not symbol:
                continue
            ranked.append((symbol, float(item.get("display_abs_spread_pct") or 0.0)))

        ranked.sort(key=lambda entry: entry[1], reverse=True)
        symbols: list[str] = []
        seen: set[str] = set()
        for symbol, _score in ranked:
            if symbol in seen:
                continue
            symbols.append(symbol)
            seen.add(symbol)
            if len(symbols) >= self.max_symbols:
                break

        if self._selected_symbol:
            if self._selected_symbol in symbols:
                symbols.remove(self._selected_symbol)
            symbols = [self._selected_symbol, *symbols]

        self._symbols = symbols[:self.max_symbols]

        if snapshot_getter:
            refreshed: dict[str, Any] = {}
            for symbol in self._symbols:
                snapshot = snapshot_getter(symbol)
                if snapshot is not None:
                    refreshed[symbol] = snapshot
            self._seed_snapshots = refreshed
        else:
            self._seed_snapshots = {
                symbol: snapshot
                for symbol, snapshot in self._seed_snapshots.items()
                if symbol in self._symbols
            }
        return self.symbols

    def get_seed_snapshot(self, canonical_symbol: str | None):
        symbol = self._normalize_symbol(canonical_symbol)
        if not symbol:
            return None
        return self._seed_snapshots.get(symbol)

    @staticmethod
    def _normalize_symbol(canonical_symbol: str | None) -> str | None:
        symbol = str(canonical_symbol or "").upper().strip()
        return symbol or None
