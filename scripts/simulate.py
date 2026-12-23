"""
G2 Load & Concurrency Simulator for Tomato Dispatch Backend.
Simulates N moving riders (default 100) and M orders (default 300) concurrently,
including 5-second GPS movement pings, signed payment webhooks, async offer polling/acceptance,
full pickup -> delivery lifecycle, and hard invariant auditing.
"""

import argparse
import concurrent.futures
import hashlib
import hmac
import json
import random
import threading
import time
import uuid
from typing import Dict, List

import requests


def sign_webhook(secret: str, raw: bytes) -> str:
    t = int(time.time())
    sig = hmac.new(secret.encode("utf-8"), f"{t}.".encode("utf-8") + raw, hashlib.sha256).hexdigest()
    return f"t={t},v1={sig}"


def run_simulation(
    base_url: str,
    num_riders: int = 100,
    num_orders: int = 300,
    num_restaurants: int = 15,
    num_customers: int = 60,
    rider_capacity: int = 2,
    webhook_secret: str = "whsec_aiopen_r2_test",
    timeout_seconds: float = 110.0,
) -> Dict:
    t0 = time.time()
    boot_session = requests.Session()

    near = {"lat": 28.5355, "lng": 77.3910}
    resp = boot_session.post(
        f"{base_url}/api/eval/actors",
        json={
            "riders": num_riders,
            "restaurants": num_restaurants,
            "customers": num_customers,
            "near": near,
            "rider_capacity": rider_capacity,
        },
        timeout=30,
    )
    resp.raise_for_status()
    actors = resp.json()
    riders = actors["riders"]
    restaurants = actors["restaurants"]
    customers = actors["customers"]

    stop_event = threading.Event()
    stats_lock = threading.Lock()
    stats = {
        "orders_created": 0,
        "orders_ready": 0,
        "offers_accepted": 0,
        "orders_delivered": 0,
        "accept_conflicts_409": 0,
        "pings_sent": 0,
        "errors": [],
        "assigned_order_to_riders": {},
        "rider_max_concurrent": {r["id"]: 0 for r in riders},
    }
    rider_active_local = {r["id"]: 0 for r in riders}
    rider_coords = {
        r["id"]: [near["lat"] + random.uniform(-0.015, 0.015), near["lng"] + random.uniform(-0.015, 0.015)]
        for r in riders
    }

    # Partition riders across 20 worker threads (5 riders/thread = 100 independent moving riders)
    num_rider_workers = min(20, max(1, len(riders)))
    rider_shards: List[List[Dict]] = [[] for _ in range(num_rider_workers)]
    for idx, r_obj in enumerate(riders):
        rider_shards[idx % num_rider_workers].append(r_obj)

    def rider_shard_worker(shard: List[Dict]):
        s = requests.Session()
        state = {
            r["id"]: {
                "headers": {"Authorization": f"Bearer {r['token']}", "Content-Type": "application/json"},
                "my_orders": [],
                "last_ping": 0.0,
            }
            for r in shard
        }
        while not stop_event.is_set():
            did_work = False
            for r_obj in shard:
                if stop_event.is_set():
                    break
                rid = r_obj["id"]
                st = state[rid]
                headers = st["headers"]
                now = time.time()

                # Moving GPS ping every 5s per rider (matches spec)
                if now - st["last_ping"] >= 5.0:
                    rider_coords[rid][0] += random.uniform(-0.0008, 0.0008)
                    rider_coords[rid][1] += random.uniform(-0.0008, 0.0008)
                    try:
                        pr = s.post(
                            f"{base_url}/api/riders/{rid}/location",
                            json={"lat": round(rider_coords[rid][0], 6), "lng": round(rider_coords[rid][1], 6)},
                            headers=headers,
                            timeout=20,
                        )
                        if pr.status_code == 200:
                            with stats_lock:
                                stats["pings_sent"] += 1
                    except Exception:
                        pass
                    st["last_ping"] = now

                # Poll active pending offers
                try:
                    orr = s.get(f"{base_url}/api/riders/{rid}/offers", headers=headers, timeout=20)
                    if orr.status_code == 200:
                        for off in orr.json().get("offers", []):
                            did_work = True
                            acc = s.post(
                                f"{base_url}/api/riders/{rid}/offers/{off['offer_id']}/accept",
                                headers=headers,
                                timeout=20,
                            )
                            if acc.status_code == 200:
                                oid = off["order_id"]
                                st["my_orders"].append({"order_id": oid, "accepted_at": time.time(), "picked_up": False})
                                with stats_lock:
                                    stats["offers_accepted"] += 1
                                    stats["assigned_order_to_riders"].setdefault(oid, set()).add(rid)
                                    rider_active_local[rid] += 1
                                    if rider_active_local[rid] > stats["rider_max_concurrent"][rid]:
                                        stats["rider_max_concurrent"][rid] = rider_active_local[rid]
                            elif acc.status_code == 409:
                                with stats_lock:
                                    stats["accept_conflicts_409"] += 1
                except Exception as exc:
                    with stats_lock:
                        stats["errors"].append(f"rider_poll:{exc}")

                # Advance carried orders through PICKED_UP -> DELIVERED
                still_active = []
                for item in st["my_orders"]:
                    age = time.time() - item["accepted_at"]
                    if not item["picked_up"] and age >= 0.15:
                        did_work = True
                        pk = s.post(
                            f"{base_url}/api/orders/{item['order_id']}/status",
                            json={"status": "PICKED_UP"},
                            headers=headers,
                            timeout=20,
                        )
                        if pk.status_code == 200:
                            item["picked_up"] = True
                        still_active.append(item)
                    elif item["picked_up"] and age >= 0.35:
                        did_work = True
                        dl = s.post(
                            f"{base_url}/api/orders/{item['order_id']}/status",
                            json={"status": "DELIVERED"},
                            headers=headers,
                            timeout=20,
                        )
                        if dl.status_code == 200:
                            with stats_lock:
                                stats["orders_delivered"] += 1
                                rider_active_local[rid] = max(0, rider_active_local[rid] - 1)
                        else:
                            still_active.append(item)
                    else:
                        still_active.append(item)
                st["my_orders"] = still_active

            time.sleep(0.05 if did_work else 0.30)

    rider_threads = [threading.Thread(target=rider_shard_worker, args=(sh,), daemon=True) for sh in rider_shards]
    for t in rider_threads:
        t.start()

    thread_local = threading.local()

    def _prod_session() -> requests.Session:
        s = getattr(thread_local, "s", None)
        if s is None:
            s = requests.Session()
            thread_local.s = s
        return s

    def produce_order(idx: int):
        s = _prod_session()
        cust = customers[idx % len(customers)]
        rest = restaurants[idx % len(restaurants)]
        total = round(150.0 + (idx % 10) * 35.0, 2)
        idem = f"sim-ord-{uuid.uuid4().hex}"
        cr = s.post(
            f"{base_url}/api/orders",
            json={
                "restaurant_id": rest["id"],
                "items": [{"name": "Combo Meal", "price": total, "quantity": 1}],
                "delivery_location": {
                    "lat": round(near["lat"] + random.uniform(-0.02, 0.02), 6),
                    "lng": round(near["lng"] + random.uniform(-0.02, 0.02), 6),
                },
            },
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem, "Content-Type": "application/json"},
            timeout=10,
        )
        if cr.status_code not in (200, 201):
            with stats_lock:
                stats["errors"].append(f"create:{cr.status_code}:{cr.text[:120]}")
            return
        oid = cr.json()["id"]
        with stats_lock:
            stats["orders_created"] += 1

        wh_payload = {
            "id": f"evt_sim_{uuid.uuid4().hex[:12]}",
            "type": "payment.succeeded",
            "data": {"order_id": oid, "amount": total},
        }
        raw = json.dumps(wh_payload, separators=(",", ":")).encode("utf-8")
        wh = s.post(
            f"{base_url}/api/payments/webhook",
            data=raw,
            headers={"Content-Type": "application/json", "X-Signature": sign_webhook(webhook_secret, raw)},
            timeout=10,
        )
        if wh.status_code != 200:
            with stats_lock:
                stats["errors"].append(f"webhook:{wh.status_code}:{wh.text[:120]}")
            return

        rd = s.post(
            f"{base_url}/api/orders/{oid}/status",
            json={"status": "READY"},
            headers={"Authorization": f"Bearer {rest['token']}", "Content-Type": "application/json"},
            timeout=10,
        )
        if rd.status_code == 200:
            with stats_lock:
                stats["orders_ready"] += 1
        else:
            with stats_lock:
                stats["errors"].append(f"ready:{rd.status_code}:{rd.text[:120]}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        list(pool.map(produce_order, range(num_orders)))

    deadline = t0 + timeout_seconds
    while time.time() < deadline:
        with stats_lock:
            if stats["orders_delivered"] >= num_orders:
                break
        time.sleep(0.15)

    stop_event.set()
    for t in rider_threads:
        t.join(timeout=2.0)

    elapsed = round(time.time() - t0, 2)
    server_metrics = boot_session.get(f"{base_url}/api/ops/metrics", timeout=10).json()
    double_assigned_client = sum(1 for rset in stats["assigned_order_to_riders"].values() if len(rset) > 1)
    max_cap_observed = max(stats["rider_max_concurrent"].values()) if stats["rider_max_concurrent"] else 0

    summary = {
        "elapsed_seconds": elapsed,
        "num_riders": num_riders,
        "num_orders": num_orders,
        "rider_capacity": rider_capacity,
        "orders_created": stats["orders_created"],
        "orders_ready": stats["orders_ready"],
        "offers_accepted": stats["offers_accepted"],
        "orders_delivered": stats["orders_delivered"],
        "pings_sent": stats["pings_sent"],
        "accept_conflicts_409": stats["accept_conflicts_409"],
        "double_assigned_client": double_assigned_client,
        "double_assigned_server": server_metrics["double_assigned_orders"],
        "capacity_violations_server": server_metrics["rider_capacity_violations"],
        "max_concurrent_orders_per_rider_observed": max_cap_observed,
        "batched_orders_server": server_metrics["batched_orders"],
        "error_count": len(stats["errors"]),
        "sample_errors": stats["errors"][:5],
    }
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tomato Dispatch Load Simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=300)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--timeout", type=float, default=110.0)
    args = parser.parse_args()
    result = run_simulation(
        base_url=args.base_url,
        num_riders=args.riders,
        num_orders=args.orders,
        rider_capacity=args.capacity,
        timeout_seconds=args.timeout,
    )
    print(json.dumps(result, indent=2))
    assert result["double_assigned_client"] == 0, "Double assignment detected on client!"
    assert result["double_assigned_server"] == 0, "Double assignment detected on server!"
    assert result["capacity_violations_server"] == 0, "Rider capacity violation detected!"
    assert result["max_concurrent_orders_per_rider_observed"] <= args.capacity, "Rider exceeded capacity!"
    assert result["orders_delivered"] == args.orders, f"Only {result['orders_delivered']}/{args.orders} delivered!"
