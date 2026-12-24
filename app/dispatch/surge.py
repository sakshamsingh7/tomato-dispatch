import threading
import time
from typing import Any, Dict, List, Tuple

from app.cache.redis_backend import RedisBackend
from app.config import Settings
from app.db.store import DataStore


class SurgeEngine:
    """
    Bonus: Spatial grid surge-aware pricing & dispatch radius controller.
    Computes local demand/supply ratio per ~1.1 km lat/lng cell (2 decimal places)
    using indexed unassigned READY orders vs online available rider slots.
    """

    def __init__(self, settings: Settings, store: DataStore, cache: RedisBackend):
        self.settings = settings
        self.store = store
        self.cache = cache
        self._cache_lock = threading.Lock()
        self._zone_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._cache_ttl_seconds = 1.5

    def cell_key(self, lat: float, lng: float) -> str:
        p = self.settings.surge_grid_precision
        return f"{round(lat, p):.{p}f},{round(lng, p):.{p}f}"

    def evaluate_zone(self, lat: float, lng: float, bypass_cache: bool = False) -> Dict[str, Any]:
        target_cell = self.cell_key(lat, lng)
        if not self.settings.enable_surge:
            return {
                "zone": target_cell,
                "surge_active": False,
                "surge_multiplier": 1.0,
                "demand_orders": 0,
                "available_capacity": 0,
                "recommended_radius_km": self.settings.dispatch_initial_radius_km,
            }

        now = time.time()
        if not bypass_cache:
            with self._cache_lock:
                cached = self._zone_cache.get(target_cell)
                if cached and (now - cached[0]) <= self._cache_ttl_seconds:
                    return dict(cached[1])

        cutoff = now - self.settings.rider_offline_seconds
        nearby = self.cache.search_nearby_riders(lat, lng, radius_km=self.settings.dispatch_initial_radius_km, limit=200)
        nearby_ids = [rid for rid, _, _, _ in nearby]
        last_seen_map = self.cache.get_riders_last_seen(nearby_ids)
        online_ids = [
            rid for rid in nearby_ids
            if (last_seen_map.get(rid) or 0.0) >= cutoff
        ]
        rider_rows = self.store.get_riders_by_ids(online_ids)
        available_capacity = sum(
            max(0, int(r["capacity"]) - int(r["active_orders"]))
            for r in rider_rows.values()
        )

        coords = self.store.get_unassigned_ready_order_coords()
        demand = sum(1 for (plat, plng) in coords if self.cell_key(plat, plng) == target_cell)

        ratio = demand / max(1, available_capacity)
        if demand >= 3 and ratio >= 2.0:
            mult = 1.75
            rec_radius = min(self.settings.dispatch_max_radius_km, self.settings.dispatch_initial_radius_km * 3.0)
        elif demand >= 2 and ratio >= 1.2:
            mult = 1.35
            rec_radius = min(self.settings.dispatch_max_radius_km, self.settings.dispatch_initial_radius_km * 2.0)
        elif available_capacity == 0 and demand >= 1:
            mult = 1.5
            rec_radius = min(self.settings.dispatch_max_radius_km, self.settings.dispatch_initial_radius_km * 2.5)
        else:
            mult = 1.0
            rec_radius = self.settings.dispatch_initial_radius_km

        result = {
            "zone": target_cell,
            "surge_active": mult > 1.0,
            "surge_multiplier": round(mult, 2),
            "demand_orders": demand,
            "available_capacity": available_capacity,
            "demand_supply_ratio": round(ratio, 2),
            "recommended_radius_km": round(rec_radius, 2),
        }
        with self._cache_lock:
            self._zone_cache[target_cell] = (now, result)
        return dict(result)

    def get_all_active_zones(self) -> List[Dict[str, Any]]:
        coords = self.store.get_unassigned_ready_order_coords()
        seen = set()
        zones: List[Dict[str, Any]] = []
        for lat, lng in coords:
            ck = self.cell_key(lat, lng)
            if ck not in seen:
                seen.add(ck)
                zones.append(self.evaluate_zone(lat, lng, bypass_cache=True))
        return zones
