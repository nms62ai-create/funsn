"""Binance local-orderbook and heatmap helpers for Liquidity Catch."""

from __future__ import annotations

from collections import deque
from statistics import median


class LocalOrderbook:
    """Minimal in-memory orderbook fed by REST snapshot + diff depth."""

    def __init__(self):
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.last_update_id: int | None = None

    def apply_snapshot(self, bids: list, asks: list, last_update_id: int) -> None:
        self.bids = self._normalize_side(bids)
        self.asks = self._normalize_side(asks)
        self.last_update_id = int(last_update_id)

    def apply_diff(self, event: dict) -> bool:
        if self.last_update_id is None:
            return False

        update_id = int(event.get("u", 0) or 0)
        first_update_id = int(event.get("U", 0) or 0)
        previous_update_id = int(event.get("pu", 0) or 0)
        current_update_id = int(self.last_update_id)

        if update_id <= current_update_id:
            return False

        bridged_by_range = (
            first_update_id > 0
            and first_update_id <= current_update_id + 1 <= update_id
        )

        if previous_update_id != current_update_id and not bridged_by_range:
            return False

        self._apply_side_updates(self.bids, event.get("b", []))
        self._apply_side_updates(self.asks, event.get("a", []))
        self.last_update_id = update_id
        return True

    @staticmethod
    def _normalize_side(levels: list) -> dict[float, float]:
        normalized: dict[float, float] = {}
        for price, qty in levels:
            price_value = float(price)
            qty_value = float(qty)
            if qty_value > 0:
                normalized[price_value] = qty_value
        return normalized

    @staticmethod
    def _apply_side_updates(side: dict[float, float], levels: list) -> None:
        for price, qty in levels:
            price_value = float(price)
            qty_value = float(qty)
            if qty_value <= 0:
                side.pop(price_value, None)
            else:
                side[price_value] = qty_value


class HeatmapAnalyzer:
    """Scores bid-liquidity zones below the current reference price."""

    def __init__(self, bucket_size_pct: float = 0.002, persistence_window: int = 6):
        self.bucket_size_pct = float(bucket_size_pct)
        self.persistence_window = max(1, int(persistence_window))
        self._recent_zone_keys: deque[tuple[float, float]] = deque(maxlen=self.persistence_window)
        self._last_zone: dict | None = None

    def update(self, book: LocalOrderbook, reference_price: float, funding_rate: float) -> dict | None:
        zone = self._score_best_zone(book, float(reference_price), abs(float(funding_rate)))
        if zone is None:
            self._last_zone = None
            return None

        zone_key = (
            round(float(zone["price_top"]), 8),
            round(float(zone["price_bottom"]), 8),
        )
        self._recent_zone_keys.append(zone_key)
        persistence = sum(1 for key in self._recent_zone_keys if key == zone_key) / len(self._recent_zone_keys)
        zone["persistence"] = persistence
        zone["score"] = float(zone["score"]) * (0.5 + persistence)
        zone["quality"] = "strong" if zone["score"] >= 10 else "medium" if zone["score"] >= 5 else "weak"
        self._last_zone = zone
        return zone

    def best_zone(self) -> dict | None:
        return dict(self._last_zone) if self._last_zone else None

    def _score_best_zone(self, book: LocalOrderbook, reference_price: float, funding_rate_abs: float) -> dict | None:
        if reference_price <= 0 or funding_rate_abs <= 0 or not book.bids:
            return None

        bucket_abs = reference_price * self.bucket_size_pct
        min_drop_pct = max(self.bucket_size_pct, funding_rate_abs * 0.5)
        max_drop_pct = funding_rate_abs * 1.5
        expected_drop_pct = funding_rate_abs * 0.8

        candidate_levels = []
        for price, qty in sorted(book.bids.items(), reverse=True):
            if qty <= 0 or price >= reference_price:
                continue
            drop_pct = (reference_price - price) / reference_price
            if min_drop_pct <= drop_pct <= max_drop_pct:
                candidate_levels.append((price, qty, drop_pct))

        if not candidate_levels:
            return None

        average_qty = sum(qty for _, qty, _ in candidate_levels) / len(candidate_levels)
        threshold_qty = average_qty * 1.25

        strong_clusters = []
        current_cluster: list[tuple[float, float, float]] = []
        for level in candidate_levels:
            price, qty, _drop_pct = level
            if qty >= threshold_qty:
                if current_cluster and abs(current_cluster[-1][0] - price) > bucket_abs:
                    strong_clusters.append(current_cluster)
                    current_cluster = []
                current_cluster.append(level)
                continue
            if current_cluster:
                strong_clusters.append(current_cluster)
                current_cluster = []
        if current_cluster:
            strong_clusters.append(current_cluster)

        if not strong_clusters:
            strongest_level = max(candidate_levels, key=lambda item: item[1])
            strong_clusters = [[strongest_level]]

        best_zone = None
        best_score = -1.0
        for cluster in strong_clusters:
            top_price = max(level[0] for level in cluster)
            bottom_price = min(level[0] for level in cluster)
            total_qty = sum(level[1] for level in cluster)
            center_price = (top_price + bottom_price) / 2
            center_drop_pct = (reference_price - center_price) / reference_price
            proximity = max(0.0, 1.0 - abs(center_drop_pct - expected_drop_pct) / max(expected_drop_pct, 1e-9))
            width_bonus = max(1.0, len(cluster))
            score = (total_qty / max(average_qty, 1e-9)) * (0.5 + proximity) * width_bonus
            if score > best_score:
                best_score = score
                best_zone = {
                    "price_top": top_price,
                    "price_bottom": bottom_price,
                    "center_price": center_price,
                    "volume": total_qty,
                    "expected_drop_pct": expected_drop_pct,
                    "score": score,
                }

        return best_zone
