from typing import Any, Dict, List, Optional, Tuple

from app.cache.redis_backend import haversine_km
from app.config import Settings


class RouteBatcher:
    """
    Bonus: Evaluates whether a new READY order can be safely batched onto a rider
    who is already carrying 1+ active orders (while strictly staying below rider.capacity).
    Computes incremental pickup distance and dropoff detour so batched routes stay fast.
    """

    def __init__(self, settings: Settings):
        self.settings = settings

    def evaluate_batch(
        self,
        new_order: Dict[str, Any],
        rider_lat: float,
        rider_lng: float,
        active_orders: List[Dict[str, Any]],
        surge_active: bool = False,
    ) -> Tuple[bool, Optional[str], float]:
        """
        Returns (is_compatible, primary_order_id_to_batch_with, detour_penalty_km).
        """
        if not self.settings.enable_batching or not active_orders:
            return False, None, 0.0

        primary = active_orders[0]
        new_pickup = new_order["pickup_location"]
        new_drop = new_order["delivery_location"]
        pri_pickup = primary["pickup_location"]
        pri_drop = primary["delivery_location"]

        # 1. Pickup proximity: either close to the rider right now or close to the primary restaurant
        dist_rider_to_new_pickup = haversine_km(rider_lat, rider_lng, new_pickup["lat"], new_pickup["lng"])
        dist_pri_to_new_pickup = haversine_km(pri_pickup["lat"], pri_pickup["lng"], new_pickup["lat"], new_pickup["lng"])
        pickup_gap = min(dist_rider_to_new_pickup, dist_pri_to_new_pickup)

        max_pickup_gap = self.settings.batch_max_pickup_distance_km * (1.5 if surge_active else 1.0)
        if pickup_gap > max_pickup_gap:
            return False, None, 0.0

        # 2. Dropoff corridor detour: compare combined route vs separate legs
        base_leg = haversine_km(rider_lat, rider_lng, pri_drop["lat"], pri_drop["lng"])
        # Route option A: rider -> new_pickup -> pri_drop -> new_drop
        opt_a = (
            dist_rider_to_new_pickup
            + haversine_km(new_pickup["lat"], new_pickup["lng"], pri_drop["lat"], pri_drop["lng"])
            + haversine_km(pri_drop["lat"], pri_drop["lng"], new_drop["lat"], new_drop["lng"])
        )
        # Route option B: rider -> new_pickup -> new_drop -> pri_drop
        opt_b = (
            dist_rider_to_new_pickup
            + haversine_km(new_pickup["lat"], new_pickup["lng"], new_drop["lat"], new_drop["lng"])
            + haversine_km(new_drop["lat"], new_drop["lng"], pri_drop["lat"], pri_drop["lng"])
        )
        best_combined = min(opt_a, opt_b)
        new_solo = haversine_km(new_pickup["lat"], new_pickup["lng"], new_drop["lat"], new_drop["lng"])
        detour_km = max(0.0, best_combined - (base_leg + new_solo) * 0.5)

        max_detour = self.settings.batch_max_detour_km * (1.5 if surge_active else 1.0)
        if detour_km <= max_detour:
            # Small score penalty so idle riders right next door win over already-busy riders
            return True, primary["id"], round(detour_km * 0.35 + 0.5, 3)

        return False, None, 0.0
