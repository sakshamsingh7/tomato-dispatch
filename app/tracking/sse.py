import json
import time
from typing import Any, Dict, Iterator, Optional

from app.cache.redis_backend import RedisBackend
from app.config import Settings
from app.orders.service import OrderService


def format_sse(event_name: str, data: Dict[str, Any]) -> bytes:
    payload = json.dumps(data, separators=(",", ":"))
    return f"event: {event_name}\ndata: {payload}\n\n".encode("utf-8")


class TrackingSSEService:
    def __init__(self, settings: Settings, cache: RedisBackend, order_service: OrderService):
        self.settings = settings
        self.cache = cache
        self.order_service = order_service

    def stream_order(
        self,
        order_id: str,
        actor_id: str,
        actor_role: str,
        max_events: Optional[int] = None,
        timeout_seconds: Optional[float] = None,
    ) -> Iterator[bytes]:
        # Authorization + initial state check BEFORE streaming headers are sent
        snapshot = self.order_service.get_order_for_actor(order_id, actor_id, actor_role)

        # Subscribe BEFORE yielding initial snapshot so no event is missed between snapshot and live stream
        sub = self.cache.subscribe(f"tracking:order:{order_id}")

        def _generator() -> Iterator[bytes]:
            sent = 0
            started = time.time()
            try:
                initial_payload = {
                    "event": "snapshot",
                    "order_id": snapshot["id"],
                    "status": snapshot["status"],
                    "payment_status": snapshot["payment_status"],
                    "rider_id": snapshot.get("rider_id"),
                    "rider_location": snapshot.get("rider_location"),
                    "eta_seconds": snapshot.get("eta_seconds"),
                    "eta_minutes": snapshot.get("eta_minutes"),
                    "distance_remaining_km": snapshot.get("distance_remaining_km"),
                    "batched_with_order_id": snapshot.get("batched_with_order_id"),
                    "updated_at": snapshot["updated_at"],
                }
                yield format_sse("snapshot", initial_payload)
                sent += 1

                if snapshot["status"] in ("DELIVERED", "CANCELLED"):
                    return
                if max_events is not None and sent >= max_events:
                    return

                while True:
                    if timeout_seconds is not None and (time.time() - started) >= timeout_seconds:
                        return
                    wait = self.settings.sse_heartbeat_seconds
                    if timeout_seconds is not None:
                        rem = timeout_seconds - (time.time() - started)
                        if rem <= 0:
                            return
                        wait = min(wait, rem)

                    msg = sub.get(timeout=wait)
                    if msg is None:
                        yield b": keepalive\n\n"
                        continue

                    evt_type = str(msg.get("event") or "update")
                    yield format_sse(evt_type, msg)
                    sent += 1

                    if msg.get("status") in ("DELIVERED", "CANCELLED"):
                        return
                    if max_events is not None and sent >= max_events:
                        return
            finally:
                sub.close()

        return _generator()
