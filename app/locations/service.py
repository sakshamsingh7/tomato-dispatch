import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from app.cache.redis_backend import RedisBackend, haversine_km
from app.config import Settings
from app.db.store import DataStore
from app.errors import forbidden, not_found


class LocationService:
    """
    Handles high-frequency (5s) rider GPS pings without touching the primary SQL database on every ping.
    Writes directly to Redis GEO + ZSET heartbeats and fans out live ETA updates over Pub/Sub
    for any active orders assigned to the rider.
    """

    URBAN_ROAD_FACTOR = 1.35
    DEFAULT_SPEED_KMH = 22.0
    PICKUP_HANDOFF_SECONDS = 90

    def __init__(self, settings: Settings, store: DataStore, cache: RedisBackend):
        self.settings = settings
        self.store = store
        self.cache = cache
        # Lightweight cache of active order route endpoints to keep location pings zero-DB
        self._route_lock = threading.RLock()
        self._order_routes: Dict[str, Dict[str, Any]] = {}
        self._ping_count = 0

    def register_active_order_route(self, order: Dict[str, Any]) -> None:
        rider_id = order.get("rider_id")
        if not rider_id:
            return
        with self._route_lock:
            self._order_routes[order["id"]] = {
                "order_id": order["id"],
                "rider_id": rider_id,
                "status": order["status"],
                "pickup_lat": order["pickup_location"]["lat"],
                "pickup_lng": order["pickup_location"]["lng"],
                "delivery_lat": order["delivery_location"]["lat"],
                "delivery_lng": order["delivery_location"]["lng"],
                "batched_with_order_id": order.get("batched_with_order_id"),
            }
        self.cache.add_rider_active_order(rider_id, order["id"])

    def unregister_active_order_route(self, rider_id: Optional[str], order_id: str) -> None:
        with self._route_lock:
            self._order_routes.pop(order_id, None)
        if rider_id:
            self.cache.remove_rider_active_order(rider_id, order_id)

    def update_cached_order_status(self, order: Dict[str, Any]) -> None:
        if order["status"] in ("DELIVERED", "CANCELLED"):
            self.unregister_active_order_route(order.get("rider_id"), order["id"])
        elif order.get("rider_id"):
            self.register_active_order_route(order)

    def compute_eta(
        self,
        order: Dict[str, Any],
        rider_loc: Optional[Dict[str, Any]],
        speed_kmh: Optional[float] = None,
    ) -> Tuple[Optional[int], Optional[float]]:
        """
        Computes (eta_seconds, distance_remaining_km) using Haversine * urban road winding factor.
        - Before PICKED_UP: rider -> restaurant (+ handoff) -> customer.
        - After PICKED_UP: rider -> customer.
        - Terminal states: 0s / 0km.
        """
        status = order["status"]
        if status in ("DELIVERED", "CANCELLED"):
            return 0, 0.0

        pickup = order["pickup_location"]
        delivery = order["delivery_location"]
        eff_speed = self.DEFAULT_SPEED_KMH
        if speed_kmh is not None and 5.0 <= speed_kmh <= 80.0:
            eff_speed = speed_kmh

        if not rider_loc:
            # Estimate baseline prep + delivery before a rider is assigned
            trip_km = haversine_km(pickup["lat"], pickup["lng"], delivery["lat"], delivery["lng"]) * self.URBAN_ROAD_FACTOR
            travel_s = int((trip_km / eff_speed) * 3600)
            prep_buffer = 600 if status in ("PLACED", "ACCEPTED") else 240
            return max(60, travel_s + prep_buffer), round(trip_km, 3)

        rlat = float(rider_loc["lat"])
        rlng = float(rider_loc["lng"])

        if status == "PICKED_UP":
            rem_km = haversine_km(rlat, rlng, delivery["lat"], delivery["lng"]) * self.URBAN_ROAD_FACTOR
            eta_s = int((rem_km / eff_speed) * 3600)
            return max(30, eta_s) if rem_km > 0.05 else 30, round(rem_km, 3)

        # Rider assigned and heading to restaurant (READY)
        to_rest_km = haversine_km(rlat, rlng, pickup["lat"], pickup["lng"]) * self.URBAN_ROAD_FACTOR
        rest_to_cust_km = haversine_km(pickup["lat"], pickup["lng"], delivery["lat"], delivery["lng"]) * self.URBAN_ROAD_FACTOR
        total_km = to_rest_km + rest_to_cust_km
        eta_s = int((total_km / eff_speed) * 3600) + self.PICKUP_HANDOFF_SECONDS
        if order.get("batched_with_order_id"):
            # Account for one extra stop on a batched 2-order route
            eta_s += 180
        return max(60, eta_s), round(total_km, 3)

    def ingest_ping(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        actor_id: str,
        actor_role: str,
        speed_kmh: Optional[float] = None,
        heading: Optional[float] = None,
        timestamp: Optional[float] = None,
    ) -> Dict[str, Any]:
        if actor_role == "rider" and actor_id != rider_id:
            raise forbidden("Riders can only update their own location", code="FORBIDDEN_RIDER_ACCESS")

        now = float(timestamp) if timestamp is not None else time.time()
        cutoff = time.time() - self.settings.rider_offline_seconds

        # Validate rider exists (fast lookup only if unseen in cache)
        if self.cache.get_rider_last_seen(rider_id) is None:
            rider = self.store.get_rider(rider_id)
            if not rider:
                raise not_found(f"Rider '{rider_id}' not found", code="RIDER_NOT_FOUND")
            # Mark online in DB once when reconnecting from cold/offline state
            if now >= cutoff and not rider.get("is_online"):
                self.store.mark_rider_online_snapshot(rider_id, lat, lng, time.time())

        self.cache.update_rider_location(
            rider_id=rider_id,
            lat=lat,
            lng=lng,
            timestamp=now,
            speed_kmh=speed_kmh,
            heading=heading,
        )
        self._ping_count += 1

        if now < cutoff:
            self.cache.prune_offline_riders(cutoff)
            self.store.set_riders_offline([rider_id])
            self.store.expire_pending_offers_for_riders([rider_id])

        # Fan out live tracking updates to every active order carried by this rider
        active_order_ids = self.cache.get_rider_active_orders(rider_id)
        rider_loc = {"lat": lat, "lng": lng, "updated_at": now, "speed_kmh": speed_kmh, "heading": heading}
        published_orders: List[str] = []

        for oid in active_order_ids:
            with self._route_lock:
                route = self._order_routes.get(oid)
            if not route:
                # Rehydrate cache if worker/process restarted
                order = self.store.get_order(oid)
                if not order or order["status"] in ("DELIVERED", "CANCELLED") or order["rider_id"] != rider_id:
                    self.cache.remove_rider_active_order(rider_id, oid)
                    continue
                self.register_active_order_route(order)
                with self._route_lock:
                    route = self._order_routes.get(oid)

            order_view = {
                "id": route["order_id"],
                "status": route["status"],
                "pickup_location": {"lat": route["pickup_lat"], "lng": route["pickup_lng"]},
                "delivery_location": {"lat": route["delivery_lat"], "lng": route["delivery_lng"]},
                "batched_with_order_id": route.get("batched_with_order_id"),
            }
            eta_s, dist_km = self.compute_eta(order_view, rider_loc, speed_kmh=speed_kmh)
            event = {
                "event": "location_update",
                "order_id": oid,
                "status": route["status"],
                "rider_id": rider_id,
                "rider_location": {"lat": lat, "lng": lng},
                "eta_seconds": eta_s,
                "eta_minutes": round(eta_s / 60.0, 1) if eta_s is not None else None,
                "distance_remaining_km": dist_km,
                "updated_at": now,
            }
            self.cache.publish(f"tracking:order:{oid}", event)
            published_orders.append(oid)

        return {
            "rider_id": rider_id,
            "lat": lat,
            "lng": lng,
            "is_online": now >= cutoff,
            "updated_at": now,
            "active_orders_notified": len(published_orders),
        }

    def is_rider_online(self, rider_id: str, now: Optional[float] = None) -> bool:
        ts = self.cache.get_rider_last_seen(rider_id)
        if ts is None:
            return False
        ref = now if now is not None else time.time()
        return (ref - ts) <= self.settings.rider_offline_seconds

    def sweep_offline_riders(self) -> List[str]:
        cutoff = time.time() - self.settings.rider_offline_seconds
        offline_ids = self.cache.prune_offline_riders(cutoff)
        if offline_ids:
            self.store.set_riders_offline(offline_ids)
            self.store.expire_pending_offers_for_riders(offline_ids)
        return offline_ids

    @property
    def total_pings_ingested(self) -> int:
        return self._ping_count
