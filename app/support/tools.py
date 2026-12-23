import time
from typing import Any, Dict, List

from app.cache.redis_backend import RedisBackend
from app.config import Settings
from app.db.store import DataStore
from app.locations.service import LocationService


class SupportToolset:
    """
    Real, read-only tool functions called by the AI support agent.
    Every fact returned by /api/support/ask is grounded directly in these tool calls.
    """

    def __init__(
        self,
        settings: Settings,
        store: DataStore,
        cache: RedisBackend,
        location_service: LocationService,
    ):
        self.settings = settings
        self.store = store
        self.cache = cache
        self.location_service = location_service

    def get_tool_declarations(self) -> List[Dict[str, Any]]:
        return [
            {
                "name": "get_order_details",
                "description": "Fetch current authoritative order status, payment status, timestamps, rider assignment, and surge/batching metadata.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"order_id": {"type": "STRING"}},
                    "required": ["order_id"],
                },
            },
            {
                "name": "get_order_events",
                "description": "Fetch the chronological audit timeline of state changes and dispatch attempts for an order.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"order_id": {"type": "STRING"}},
                    "required": ["order_id"],
                },
            },
            {
                "name": "get_dispatch_status",
                "description": "Fetch dispatch offer history including pending, rejected, and timed-out offers for an order.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"order_id": {"type": "STRING"}},
                    "required": ["order_id"],
                },
            },
            {
                "name": "get_live_tracking",
                "description": "Fetch live rider GPS coordinates, online heartbeat status, distance remaining, and live ETA for an order.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"order_id": {"type": "STRING"}},
                    "required": ["order_id"],
                },
            },
        ]

    def execute_tool(self, tool_name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        order_id = str(args.get("order_id", ""))
        if tool_name == "get_order_details":
            return self.get_order_details(order_id)
        if tool_name == "get_order_events":
            return self.get_order_events(order_id)
        if tool_name == "get_dispatch_status":
            return self.get_dispatch_status(order_id)
        if tool_name == "get_live_tracking":
            return self.get_live_tracking(order_id)
        return {"error": f"Unknown tool '{tool_name}'"}

    def get_order_details(self, order_id: str) -> Dict[str, Any]:
        order = self.store.get_order(order_id)
        if not order:
            return {"found": False, "order_id": order_id}
        now = time.time()
        return {
            "found": True,
            "order_id": order["id"],
            "status": order["status"],
            "payment_status": order["payment_status"],
            "total": order["total"],
            "restaurant_id": order["restaurant_id"],
            "rider_id": order["rider_id"],
            "surge_multiplier": order["surge_multiplier"],
            "batched_with_order_id": order["batched_with_order_id"],
            "elapsed_minutes": round((now - float(order["created_at"])) / 60.0, 2),
            "ready_wait_minutes": round((now - float(order["ready_at"])) / 60.0, 2) if order.get("ready_at") else None,
            "assigned_at": order.get("assigned_at"),
            "picked_up_at": order.get("picked_up_at"),
            "delivered_at": order.get("delivered_at"),
        }

    def get_order_events(self, order_id: str) -> Dict[str, Any]:
        events = self.store.get_order_events(order_id)
        return {
            "order_id": order_id,
            "event_count": len(events),
            "events": [
                {
                    "event_type": e["event_type"],
                    "actor_role": e["actor_role"],
                    "details": e["details"],
                    "created_at": e["created_at"],
                }
                for e in events[-15:]
            ],
        }

    def get_dispatch_status(self, order_id: str) -> Dict[str, Any]:
        offers = self.store.get_offers_for_order(order_id)
        now = time.time()
        expired_count = sum(1 for o in offers if o["status"] == "EXPIRED")
        rejected_count = sum(1 for o in offers if o["status"] == "REJECTED")
        pending = [o for o in offers if o["status"] == "PENDING" and float(o["expires_at"]) > now]
        accepted = [o for o in offers if o["status"] == "ACCEPTED"]
        return {
            "order_id": order_id,
            "total_offers_sent": len(offers),
            "expired_offers": expired_count,
            "rejected_offers": rejected_count,
            "active_pending_offer": pending[0]["id"] if pending else None,
            "accepted_rider_id": accepted[0]["rider_id"] if accepted else None,
        }

    def get_live_tracking(self, order_id: str) -> Dict[str, Any]:
        order = self.store.get_order(order_id)
        if not order:
            return {"found": False, "order_id": order_id}
        rider_id = order.get("rider_id")
        rider_loc = self.cache.get_rider_location(rider_id) if rider_id else None
        is_online = self.location_service.is_rider_online(rider_id) if rider_id else False
        eta_s, dist_km = self.location_service.compute_eta(order, rider_loc)
        return {
            "found": True,
            "order_id": order_id,
            "status": order["status"],
            "rider_id": rider_id,
            "rider_online": is_online,
            "rider_location": {"lat": rider_loc["lat"], "lng": rider_loc["lng"]} if rider_loc else None,
            "eta_seconds": eta_s,
            "eta_minutes": round(eta_s / 60.0, 1) if eta_s is not None else None,
            "distance_remaining_km": dist_km,
        }

    def classify_delay(
        self,
        details: Dict[str, Any],
        dispatch: Dict[str, Any],
        tracking: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Deterministic ops delay classifier grounded purely in observed tool outputs."""
        status = details["status"]
        payment_status = details["payment_status"]
        elapsed_min = float(details.get("elapsed_minutes") or 0.0)
        ready_wait_min = details.get("ready_wait_minutes")
        rider_id = details.get("rider_id")

        if status == "DELIVERED":
            return {
                "delay_reason": "ALREADY_DELIVERED",
                "is_late": False,
                "severity": "LOW",
                "elapsed_minutes": elapsed_min,
                "recommended_action": "No action needed; order is already delivered.",
            }
        if status == "CANCELLED":
            return {
                "delay_reason": "ORDER_CANCELLED",
                "is_late": False,
                "severity": "LOW",
                "elapsed_minutes": elapsed_min,
                "recommended_action": "Order was cancelled; verify refund if payment was captured.",
            }
        if status == "PLACED" and payment_status != "PAID":
            return {
                "delay_reason": "PAYMENT_PENDING",
                "is_late": elapsed_min > 3.0,
                "severity": "MEDIUM" if elapsed_min > 3.0 else "LOW",
                "elapsed_minutes": elapsed_min,
                "recommended_action": "Confirm payment webhook completion or prompt customer to retry payment.",
            }
        if status == "ACCEPTED":
            is_late = elapsed_min > 20.0
            return {
                "delay_reason": "RESTAURANT_PREP_DELAY" if is_late else "NONE_ON_TIME",
                "is_late": is_late,
                "severity": "HIGH" if elapsed_min > 35.0 else ("MEDIUM" if is_late else "LOW"),
                "elapsed_minutes": elapsed_min,
                "recommended_action": "Check kitchen prep SLA with restaurant." if is_late else "Restaurant is preparing the order within SLA.",
            }
        if status == "READY" and not rider_id:
            expired = int(dispatch.get("expired_offers") or 0)
            rejected = int(dispatch.get("rejected_offers") or 0)
            if expired > 0 or rejected > 0:
                return {
                    "delay_reason": "RIDER_OFFER_TIMEOUTS",
                    "is_late": True,
                    "severity": "HIGH" if (expired + rejected) >= 2 else "MEDIUM",
                    "elapsed_minutes": elapsed_min,
                    "recommended_action": "Expand dispatch radius or trigger surge incentive; prior rider offers timed out or were rejected.",
                }
            return {
                "delay_reason": "NO_RIDER_AVAILABLE",
                "is_late": bool(ready_wait_min and ready_wait_min > 2.0),
                "severity": "HIGH" if (ready_wait_min and ready_wait_min > 5.0) else "MEDIUM",
                "elapsed_minutes": elapsed_min,
                "recommended_action": "Await async dispatch match or widen zone radius under surge.",
            }
        if status == "READY" and rider_id:
            if not tracking.get("rider_online"):
                return {
                    "delay_reason": "RIDER_OFFLINE",
                    "is_late": True,
                    "severity": "HIGH",
                    "elapsed_minutes": elapsed_min,
                    "recommended_action": "Rider heartbeat stale (>60s); contact rider or consider reassignment.",
                }
            if details.get("batched_with_order_id"):
                return {
                    "delay_reason": "BATCHED_DELIVERY_STOP",
                    "is_late": bool(ready_wait_min and ready_wait_min > 10.0),
                    "severity": "LOW",
                    "elapsed_minutes": elapsed_min,
                    "recommended_action": "Order is batched with another nearby route stop; monitor combined ETA.",
                }
            is_late = bool(ready_wait_min and ready_wait_min > 10.0)
            return {
                "delay_reason": "RIDER_PICKUP_DELAY" if is_late else "NONE_ON_TIME",
                "is_late": is_late,
                "severity": "MEDIUM" if is_late else "LOW",
                "elapsed_minutes": elapsed_min,
                "recommended_action": "Rider en route to restaurant pickup.",
            }
        if status == "PICKED_UP":
            if not tracking.get("rider_online"):
                return {
                    "delay_reason": "RIDER_OFFLINE",
                    "is_late": True,
                    "severity": "HIGH",
                    "elapsed_minutes": elapsed_min,
                    "recommended_action": "Rider GPS silent (>60s) during delivery; trigger ops check-in.",
                }
            if details.get("batched_with_order_id"):
                return {
                    "delay_reason": "BATCHED_DELIVERY_STOP",
                    "is_late": elapsed_min > 35.0,
                    "severity": "MEDIUM" if elapsed_min > 35.0 else "LOW",
                    "elapsed_minutes": elapsed_min,
                    "recommended_action": "Rider is delivering a batched route; share live ETA with customer.",
                }
            is_late = elapsed_min > 35.0
            return {
                "delay_reason": "TRAFFIC_OR_TRANSIT_DELAY" if is_late else "NONE_ON_TIME",
                "is_late": is_late,
                "severity": "MEDIUM" if is_late else "LOW",
                "elapsed_minutes": elapsed_min,
                "recommended_action": "Monitor rider movement on live tracking." if is_late else "Rider is on track for delivery.",
            }
        return {
            "delay_reason": "NONE_ON_TIME",
            "is_late": False,
            "severity": "LOW",
            "elapsed_minutes": elapsed_min,
            "recommended_action": "Continue standard monitoring.",
        }
