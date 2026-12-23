import math
import time
import uuid
from typing import Any, Dict, List

from app.auth.jwt_auth import create_access_token, hash_password
from app.cache.redis_backend import RedisBackend
from app.config import Settings
from app.db.store import DataStore
from app.errors import forbidden
from app.models import EvalActorsRequest


class EvalHookService:
    """
    Implements the exact automated evaluation bootstrap hook:
      POST /api/eval/actors
    Seeds riders, restaurants, and customers in DB, issues valid JWTs, and immediately
    seeds every created rider in Redis GEO + last_seen so dispatch works out of the box.
    """

    def __init__(self, settings: Settings, store: DataStore, cache: RedisBackend):
        self.settings = settings
        self.store = store
        self.cache = cache

    def create_actors(self, req: EvalActorsRequest) -> Dict[str, Any]:
        if not self.settings.enable_eval_hooks:
            raise forbidden("Evaluation hooks are disabled on this deployment", code="EVAL_HOOKS_DISABLED")

        now = time.time()
        base_lat = req.near.lat
        base_lng = req.near.lng
        batch_tag = uuid.uuid4().hex[:8]
        # Pre-compute password hash once so seeding 100+ actors is fast (<50ms)
        default_pw_hash = hash_password(f"eval_pass_{batch_tag}")

        riders_out: List[Dict[str, Any]] = []
        restaurants_out: List[Dict[str, Any]] = []
        customers_out: List[Dict[str, Any]] = []

        # Seed riders in concentric rings ~150m to 1.8km around `near`
        for i in range(req.riders):
            angle = (2.0 * math.pi * i) / max(1, req.riders)
            ring_deg = 0.0015 + (i % 10) * 0.0014  # ~160m to ~1.6km
            rlat = round(base_lat + ring_deg * math.cos(angle), 6)
            rlng = round(base_lng + ring_deg * math.sin(angle), 6)
            rid = f"rider_{batch_tag}_{i+1}"
            self.store.create_user(
                email=f"{rid}@eval.tomato.local",
                password_hash=default_pw_hash,
                role="rider",
                name=f"Eval Rider {i+1}",
                lat=rlat,
                lng=rlng,
                capacity=req.rider_capacity,
                user_id=rid,
            )
            # Immediately seed Redis GEO + heartbeat so riders are online and searchable
            self.cache.update_rider_location(rider_id=rid, lat=rlat, lng=rlng, timestamp=now)
            token = create_access_token(rid, "rider", self.settings.jwt_secret, self.settings.jwt_ttl_seconds)
            riders_out.append({"id": rid, "token": token, "capacity": req.rider_capacity})

        # Seed restaurants ~50m to 800m around `near`
        for i in range(req.restaurants):
            angle = (2.0 * math.pi * i) / max(1, req.restaurants)
            ring_deg = 0.0008 + (i % 5) * 0.0012
            rest_lat = round(base_lat + ring_deg * math.cos(angle), 6)
            rest_lng = round(base_lng + ring_deg * math.sin(angle), 6)
            rest_id = f"rest_{batch_tag}_{i+1}"
            self.store.create_user(
                email=f"{rest_id}@eval.tomato.local",
                password_hash=default_pw_hash,
                role="restaurant",
                name=f"Eval Restaurant {i+1}",
                lat=rest_lat,
                lng=rest_lng,
                user_id=rest_id,
            )
            token = create_access_token(rest_id, "restaurant", self.settings.jwt_secret, self.settings.jwt_ttl_seconds)
            restaurants_out.append({"id": rest_id, "token": token})

        # Seed customers ~1km to 2.5km around `near`
        for i in range(req.customers):
            angle = (2.0 * math.pi * i) / max(1, req.customers)
            ring_deg = 0.009 + (i % 6) * 0.002
            clat = round(base_lat + ring_deg * math.cos(angle), 6)
            clng = round(base_lng + ring_deg * math.sin(angle), 6)
            cid = f"cust_{batch_tag}_{i+1}"
            self.store.create_user(
                email=f"{cid}@eval.tomato.local",
                password_hash=default_pw_hash,
                role="customer",
                name=f"Eval Customer {i+1}",
                lat=clat,
                lng=clng,
                user_id=cid,
            )
            token = create_access_token(cid, "customer", self.settings.jwt_secret, self.settings.jwt_ttl_seconds)
            customers_out.append({"id": cid, "token": token})

        return {
            "riders": riders_out,
            "restaurants": restaurants_out,
            "customers": customers_out,
        }
