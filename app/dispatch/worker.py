import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from app.cache.redis_backend import RedisBackend
from app.config import Settings
from app.db.store import DataStore
from app.dispatch.batching import RouteBatcher
from app.dispatch.surge import SurgeEngine
from app.errors import conflict, forbidden
from app.locations.service import LocationService


class DispatchService:
    """
    Asynchronous queue-driven dispatch engine:
      - Consumes READY order jobs from the async queue (never inside HTTP handlers).
      - Finds nearest online available rider via Redis GEO with surge-aware radius expansion.
      - Supports 2-order route batching for riders with spare capacity (active or pending legs).
      - Runs a dedicated 30s offer timeout sweeper that expires stale offers and re-dispatches to the next rider.
      - Runs a 60s offline-rider presence sweeper.
      - Handles concurrency-safe offer acceptance via DataStore.accept_offer_atomic().
    """

    def __init__(
        self,
        settings: Settings,
        store: DataStore,
        cache: RedisBackend,
        location_service: LocationService,
        surge_engine: SurgeEngine,
        batcher: RouteBatcher,
    ):
        self.settings = settings
        self.store = store
        self.cache = cache
        self.location_service = location_service
        self.surge_engine = surge_engine
        self.batcher = batcher

        self._stop_event = threading.Event()
        self._threads: List[threading.Thread] = []
        self._started = False
        self._start_lock = threading.Lock()
        self._dispatch_attempts = 0

    def start(self) -> None:
        with self._start_lock:
            if self._started:
                return
            self._stop_event.clear()
            workers = [
                threading.Thread(target=self._dispatch_loop, name=f"dispatch-worker-{i+1}", daemon=True)
                for i in range(max(1, self.settings.dispatch_workers))
            ]
            workers.extend(
                [
                    threading.Thread(target=self._offer_expiry_loop, name="offer-expiry-sweeper", daemon=True),
                    threading.Thread(target=self._offline_sweeper_loop, name="offline-rider-sweeper", daemon=True),
                ]
            )
            for t in workers:
                t.start()
            self._threads = workers
            self._started = True

    def stop(self) -> None:
        with self._start_lock:
            if not self._started:
                return
            self._stop_event.set()
            for t in self._threads:
                t.join(timeout=2.0)
            self._threads = []
            self._started = False

    def enqueue_order(self, order_id: str, delay_seconds: float = 0.0, reason: str = "order_ready") -> None:
        payload = {"order_id": order_id, "reason": reason, "enqueued_at": time.time()}
        if delay_seconds > 0:
            self.cache.enqueue_dispatch_delayed(payload, time.time() + delay_seconds)
        else:
            self.cache.enqueue_dispatch(payload)

    def _dispatch_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                job = self.cache.dequeue_dispatch(timeout=self.settings.dispatch_brpop_timeout_seconds)
                if job and job.get("order_id"):
                    self.process_dispatch_job(job["order_id"])
            except Exception as exc:
                print(f"[dispatch-worker] error: {exc}")
                time.sleep(0.02)

    def _offer_expiry_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                now = time.time()
                self.cache.move_due_delayed_dispatches(now)
                expired = self.store.expire_stale_offers(now)
                for offer_id, order_id, rider_id in expired:
                    self.cache.publish(
                        f"tracking:order:{order_id}",
                        {
                            "event": "offer_expired",
                            "order_id": order_id,
                            "offer_id": offer_id,
                            "rider_id": rider_id,
                            "updated_at": now,
                        },
                    )
                    self.enqueue_order(order_id, reason="offer_timeout")
            except Exception as exc:
                print(f"[offer-sweeper] error: {exc}")
            self._stop_event.wait(self.settings.offer_sweep_interval_seconds)

    def _offline_sweeper_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.location_service.sweep_offline_riders()
            except Exception as exc:
                print(f"[offline-sweeper] error: {exc}")
            self._stop_event.wait(self.settings.offline_sweep_interval_seconds)

    def process_dispatch_job(self, order_id: str) -> Optional[Dict[str, Any]]:
        self._dispatch_attempts += 1
        order = self.store.get_order(order_id)
        if not order or order["status"] != "READY" or order["rider_id"] is not None:
            return None

        pickup_lat = order["pickup_location"]["lat"]
        pickup_lng = order["pickup_location"]["lng"]
        now = time.time()
        cutoff = now - self.settings.rider_offline_seconds

        surge_info = self.surge_engine.evaluate_zone(pickup_lat, pickup_lng)
        surge_mult = float(surge_info["surge_multiplier"])
        surge_active = bool(surge_info["surge_active"])

        excluded = set(self.store.get_excluded_rider_ids(order_id))

        radii = [
            float(surge_info["recommended_radius_km"]),
            min(self.settings.dispatch_max_radius_km, float(surge_info["recommended_radius_km"]) * 2.5),
            self.settings.dispatch_max_radius_km,
        ]
        search_radii: List[float] = []
        for r in radii:
            if r not in search_radii:
                search_radii.append(r)

        selected_list: List[Tuple[float, str, float, Optional[str]]] = []

        for radius_km in search_radii:
            nearby = self.cache.search_nearby_riders(pickup_lat, pickup_lng, radius_km=radius_km, limit=150)
            if not nearby:
                continue

            cand_raw = [item for item in nearby if item[0] not in excluded]
            if not cand_raw:
                continue
            last_seen_map = self.cache.get_riders_last_seen([c[0] for c in cand_raw])
            online_candidates: List[Tuple[str, float, float, float]] = [
                (rid, dist_km, rlat, rlng)
                for rid, dist_km, rlat, rlng in cand_raw
                if (last_seen_map.get(rid) or 0.0) >= cutoff
            ]

            if not online_candidates:
                continue

            cand_ids = [c[0] for c in online_candidates]
            rider_rows = self.store.get_riders_by_ids(cand_ids)
            pending_counts = self.store.get_pending_offer_counts_by_rider(cand_ids, now)

            idle_scored: List[Tuple[float, str, float, Optional[str]]] = []
            batch_candidates: List[Tuple[str, float, float, float, int, int]] = []
            for rid, dist_km, rlat, rlng in online_candidates:
                row = rider_rows.get(rid)
                if not row:
                    continue
                active = int(row["active_orders"])
                cap = int(row["capacity"])
                pending = int(pending_counts.get(rid, 0))

                if active >= cap or (active + pending) >= cap:
                    continue

                if active == 0 and pending == 0:
                    idle_scored.append((dist_km, rid, dist_km, None))
                else:
                    batch_candidates.append((rid, dist_km, rlat, rlng, active, pending))

            scored: List[Tuple[float, str, float, Optional[str]]] = list(idle_scored)
            idle_cutoff = (
                sorted(idle_scored, key=lambda x: x[0])[7][0]
                if len(idle_scored) >= 8
                else float("inf")
            )
            # RouteBatcher penalty is always >= 0.5 km, so riders with dist_km + 0.5 >= idle_cutoff cannot beat top-8 idle riders.
            busy_to_check = [b for b in batch_candidates if b[1] + 0.5 < idle_cutoff][:25]
            if busy_to_check:
                active_ids = [b[0] for b in busy_to_check if b[4] > 0]
                active_map = self.store.get_active_orders_for_riders(active_ids) if active_ids else {}
                pending_needed_ids = [b[0] for b in busy_to_check if b[5] > 0 and not active_map.get(b[0])]
                pending_map = (
                    self.store.get_pending_offer_orders_for_riders(pending_needed_ids, now)
                    if pending_needed_ids
                    else {}
                )
                for rid, dist_km, rlat, rlng, active, pending in busy_to_check:
                    existing_orders = active_map.get(rid) or []
                    if not existing_orders and pending > 0:
                        existing_orders = pending_map.get(rid) or []
                    compatible, batched_with, penalty_km = self.batcher.evaluate_batch(
                        new_order=order,
                        rider_lat=rlat,
                        rider_lng=rlng,
                        active_orders=existing_orders,
                        surge_active=surge_active,
                    )
                    if compatible:
                        scored.append((dist_km + penalty_km, rid, dist_km, batched_with))

            if scored:
                scored.sort(key=lambda x: x[0])
                selected_list = scored[:8]
                break

        if not selected_list:
            if excluded:
                nearby_any = self.cache.search_nearby_riders(
                    pickup_lat, pickup_lng, radius_km=self.settings.dispatch_max_radius_km, limit=200
                )
                any_ids = [rid for rid, _, _, _ in nearby_any]
                any_seen = self.cache.get_riders_last_seen(any_ids)
                online_any = [rid for rid in any_ids if (any_seen.get(rid) or 0.0) >= cutoff]
                if online_any and all(rid in excluded for rid in online_any):
                    self.store.clear_excluded_riders(order_id)
            self.enqueue_order(order_id, delay_seconds=0.25, reason="no_rider_retry")
            return None

        top_candidates = [(rid, dist_km, batched_with) for _, rid, dist_km, batched_with in selected_list]
        offer, offer_status = self.store.create_dispatch_offer_for_candidates(
            order_id=order_id,
            candidates=top_candidates,
            ttl_seconds=self.settings.offer_ttl_seconds,
            surge_multiplier=surge_mult,
        )
        if not offer:
            if offer_status == "no_eligible_rider":
                self.enqueue_order(order_id, delay_seconds=0.1, reason="offer_race_retry")
            return None

        rider_id = offer["rider_id"]
        self.cache.publish(
            f"tracking:order:{order_id}",
            {
                "event": "offer_created",
                "order_id": order_id,
                "offer_id": offer["offer_id"],
                "rider_id": rider_id,
                "distance_km": offer["distance_km"],
                "batched_with_order_id": offer.get("batched_with_order_id"),
                "surge_multiplier": surge_mult,
                "expires_at": offer["expires_at"],
                "updated_at": now,
            },
        )
        return offer

    def accept_offer(self, rider_id: str, offer_id: str, actor_id: str, actor_role: str) -> Dict[str, Any]:
        if actor_role == "rider" and actor_id != rider_id:
            raise forbidden("Riders can only accept their own offers", code="FORBIDDEN_RIDER_ACCESS")

        order, expired_order_id, expired_code = self.store.accept_offer_atomic(rider_id=rider_id, offer_id=offer_id)
        if expired_order_id and expired_code:
            self.enqueue_order(expired_order_id, reason="late_accept_expired")
            raise conflict("Offer has expired and is being re-dispatched to the next rider", code=expired_code)

        self.location_service.register_active_order_route(order)
        rider_loc = self.cache.get_rider_location(rider_id)
        eta_s, dist_km = self.location_service.compute_eta(order, rider_loc)
        order["eta_seconds"] = eta_s
        order["eta_minutes"] = round(eta_s / 60.0, 1) if eta_s is not None else None
        order["distance_remaining_km"] = dist_km

        self.cache.publish(
            f"tracking:order:{order['id']}",
            {
                "event": "rider_assigned",
                "order_id": order["id"],
                "status": order["status"],
                "rider_id": rider_id,
                "rider_location": {"lat": rider_loc["lat"], "lng": rider_loc["lng"]} if rider_loc else None,
                "eta_seconds": eta_s,
                "eta_minutes": order["eta_minutes"],
                "distance_remaining_km": dist_km,
                "batched_with_order_id": order.get("batched_with_order_id"),
                "updated_at": time.time(),
            },
        )
        return {
            "accepted": True,
            "offer_id": offer_id,
            "order": order,
        }

    def reject_offer(self, rider_id: str, offer_id: str, actor_id: str, actor_role: str) -> Dict[str, Any]:
        if actor_role == "rider" and actor_id != rider_id:
            raise forbidden("Riders can only reject their own offers", code="FORBIDDEN_RIDER_ACCESS")
        order_id = self.store.reject_offer(rider_id=rider_id, offer_id=offer_id)
        self.enqueue_order(order_id, reason="offer_rejected")
        return {"rejected": True, "offer_id": offer_id, "order_id": order_id}

    @property
    def dispatch_attempts(self) -> int:
        return self._dispatch_attempts
