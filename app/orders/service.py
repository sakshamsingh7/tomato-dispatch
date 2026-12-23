import hashlib
import json
import time
from typing import Any, Dict, Optional

from app.cache.redis_backend import RedisBackend
from app.db.store import DataStore
from app.dispatch.surge import SurgeEngine
from app.dispatch.worker import DispatchService
from app.errors import bad_request, forbidden, not_found
from app.locations.service import LocationService
from app.models import CreateOrderRequest


class OrderService:
    def __init__(
        self,
        store: DataStore,
        cache: RedisBackend,
        location_service: LocationService,
        dispatch_service: DispatchService,
        surge_engine: SurgeEngine,
    ):
        self.store = store
        self.cache = cache
        self.location_service = location_service
        self.dispatch_service = dispatch_service
        self.surge_engine = surge_engine

    def create_order(
        self,
        req: CreateOrderRequest,
        customer_id: str,
        idempotency_key: Optional[str],
    ) -> tuple[Dict[str, Any], bool]:
        if idempotency_key is not None and not idempotency_key.strip():
            raise bad_request("Idempotency-Key header cannot be empty", code="INVALID_IDEMPOTENCY_KEY")
        clean_key = idempotency_key.strip() if idempotency_key else None

        restaurant = self.store.get_restaurant(req.restaurant_id)
        if not restaurant:
            raise not_found(f"Restaurant '{req.restaurant_id}' not found", code="RESTAURANT_NOT_FOUND")

        customer = self.store.get_user(customer_id)
        pickup_lat = req.pickup_location.lat if req.pickup_location else float(restaurant["lat"])
        pickup_lng = req.pickup_location.lng if req.pickup_location else float(restaurant["lng"])

        if req.delivery_location:
            delivery_lat = req.delivery_location.lat
            delivery_lng = req.delivery_location.lng
            delivery_addr = req.delivery_location.address or req.delivery_address
        elif customer and customer.get("lat") is not None and customer.get("lng") is not None:
            delivery_lat = float(customer["lat"])
            delivery_lng = float(customer["lng"])
            delivery_addr = req.delivery_address
        else:
            # Sensible offset ~1.8 km from restaurant if no coordinates supplied
            delivery_lat = pickup_lat + 0.012
            delivery_lng = pickup_lng + 0.012
            delivery_addr = req.delivery_address

        items_payload = [i.model_dump(exclude_none=True) for i in req.items]
        canonical_body = {
            "restaurant_id": req.restaurant_id,
            "items": items_payload,
            "total": req.total,
            "pickup_lat": round(pickup_lat, 6),
            "pickup_lng": round(pickup_lng, 6),
            "delivery_lat": round(delivery_lat, 6),
            "delivery_lng": round(delivery_lng, 6),
            "notes": req.notes,
        }
        request_hash = hashlib.sha256(
            json.dumps(canonical_body, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        surge_info = self.surge_engine.evaluate_zone(pickup_lat, pickup_lng)

        order, replayed = self.store.create_order_idempotent(
            customer_id=customer_id,
            restaurant_id=req.restaurant_id,
            items=items_payload,
            total=float(req.total),
            pickup_lat=pickup_lat,
            pickup_lng=pickup_lng,
            delivery_lat=delivery_lat,
            delivery_lng=delivery_lng,
            delivery_address=delivery_addr,
            notes=req.notes,
            surge_multiplier=float(surge_info["surge_multiplier"]),
            idempotency_key=clean_key,
            request_hash=request_hash,
        )
        eta_s, dist_km = self.location_service.compute_eta(order, None)
        order["eta_seconds"] = eta_s
        order["eta_minutes"] = round(eta_s / 60.0, 1) if eta_s is not None else None
        order["distance_remaining_km"] = dist_km
        return order, replayed

    def get_order_for_actor(self, order_id: str, actor_id: str, actor_role: str) -> Dict[str, Any]:
        order = self.store.get_order(order_id)
        if not order:
            raise not_found(f"Order '{order_id}' not found", code="ORDER_NOT_FOUND")
        if actor_role == "customer" and order["customer_id"] != actor_id:
            raise forbidden("Customers can only view their own orders", code="FORBIDDEN_ORDER_ACCESS")
        if actor_role == "restaurant" and order["restaurant_id"] != actor_id:
            raise forbidden("Restaurants can only view their own orders", code="FORBIDDEN_ORDER_ACCESS")
        if actor_role == "rider" and order["rider_id"] not in (None, actor_id):
            raise forbidden("Riders can only view orders assigned to them", code="FORBIDDEN_ORDER_ACCESS")

        rider_loc = self.cache.get_rider_location(order["rider_id"]) if order.get("rider_id") else None
        eta_s, dist_km = self.location_service.compute_eta(order, rider_loc)
        order["rider_location"] = (
            {"lat": rider_loc["lat"], "lng": rider_loc["lng"], "updated_at": rider_loc["updated_at"]}
            if rider_loc
            else None
        )
        order["eta_seconds"] = eta_s
        order["eta_minutes"] = round(eta_s / 60.0, 1) if eta_s is not None else None
        order["distance_remaining_km"] = dist_km
        return order

    def update_status(
        self,
        order_id: str,
        target_status: str,
        actor_id: str,
        actor_role: str,
        reason: Optional[str] = None,
    ) -> Dict[str, Any]:
        order, released_rider, should_enqueue = self.store.transition_order_status(
            order_id=order_id,
            target_status=target_status,
            actor_id=actor_id,
            actor_role=actor_role,
            reason=reason,
        )

        # Keep fast active-order route cache synced
        if released_rider:
            self.location_service.unregister_active_order_route(released_rider, order_id)
        else:
            self.location_service.update_cached_order_status(order)

        # CRITICAL: Enqueue onto async dispatch queue on READY (never dispatch synchronously in HTTP request!)
        if should_enqueue:
            self.dispatch_service.enqueue_order(order_id, reason="order_ready")

        rider_loc = self.cache.get_rider_location(order["rider_id"]) if order.get("rider_id") else None
        eta_s, dist_km = self.location_service.compute_eta(order, rider_loc)
        order["eta_seconds"] = eta_s
        order["eta_minutes"] = round(eta_s / 60.0, 1) if eta_s is not None else None
        order["distance_remaining_km"] = dist_km

        self.cache.publish(
            f"tracking:order:{order_id}",
            {
                "event": "status_update",
                "order_id": order_id,
                "status": order["status"],
                "rider_id": order.get("rider_id"),
                "rider_location": {"lat": rider_loc["lat"], "lng": rider_loc["lng"]} if rider_loc else None,
                "eta_seconds": eta_s,
                "eta_minutes": order["eta_minutes"],
                "distance_remaining_km": dist_km,
                "updated_at": time.time(),
            },
        )
        return order
