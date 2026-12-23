"""
Adversarial Automated Evaluator for Tomato Round 2 Brief.
Scores all 8 Core Rubric Categories (100 pts) + 3 Bonus Features (+30 pts) = 130 pts
against a live running Docker Compose or deployed server (PostgreSQL 16 + Redis 7).

Usage:
    python scripts/evaluator.py --base-url http://127.0.0.1:8000
"""

import argparse
import concurrent.futures
import hashlib
import hmac
import json
import os
import sys
import threading
import time
import uuid

import requests as _requests
from requests.adapters import HTTPAdapter as _HTTPAdapter
requests = _requests.Session()
_adapter = _HTTPAdapter(pool_connections=32, pool_maxsize=32)
requests.mount("https://", _adapter)
requests.mount("http://", _adapter)

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from scripts.simulate import run_simulation


def sign_wh(secret: str, raw: bytes, ts: int = None) -> str:
    t = int(time.time()) if ts is None else int(ts)
    sig = hmac.new(secret.encode("utf-8"), f"{t}.".encode("utf-8") + raw, hashlib.sha256).hexdigest()
    return f"t={t},v1={sig}"


def evaluate_live_server(base_url: str, webhook_secret: str = "whsec_aiopen_r2_test", check_rate_limit_429: bool = True):
    base_url = base_url.rstrip("/")
    scores = {}
    findings = []

    health = requests.get(f"{base_url}/health", timeout=10).json()
    if health.get("database") != "postgresql" or health.get("cache") != "redis":
        findings.append(f"Health: expected postgresql+redis, got {health}")

    def hdr(tok, extra=None):
        h = {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}
        if extra:
            h.update(extra)
        return h

    def pay(oid, amount, eid=None, ts=None, secret=webhook_secret):
        body = {"id": eid or f"evt_{uuid.uuid4().hex[:10]}", "type": "payment.succeeded", "data": {"order_id": oid, "amount": amount}}
        raw = json.dumps(body, separators=(",", ":")).encode("utf-8")
        return requests.post(
            f"{base_url}/api/payments/webhook",
            data=raw,
            headers={"Content-Type": "application/json", "X-Signature": sign_wh(secret, raw, ts=ts)},
            timeout=10,
        )

    pts = 0
    r_docs = requests.get(f"{base_url}/docs", timeout=20)
    r_oa = requests.get(f"{base_url}/openapi.json", timeout=20)
    if r_docs.status_code == 200 and r_oa.status_code == 200 and "/api/orders" in r_oa.json().get("paths", {}):
        pts += 3
    else:
        findings.append("API/Docs: /docs or /openapi.json incomplete")

    r_eval = requests.post(
        f"{base_url}/api/eval/actors",
        json={"riders": 3, "restaurants": 2, "customers": 2, "near": {"lat": 22.5355, "lng": 77.3910}, "rider_capacity": 2},
        timeout=10,
    )
    actors = r_eval.json()
    if (
        r_eval.status_code in (200, 201)
        and len(actors.get("riders", [])) == 3
        and all("id" in r and "token" in r and r.get("capacity") == 2 for r in actors["riders"])
        and len(actors.get("restaurants", [])) == 2
        and len(actors.get("customers", [])) == 2
    ):
        pts += 3
    else:
        findings.append("API/Eval: /api/eval/actors response contract mismatch")

    r_noauth = requests.get(f"{base_url}/api/orders/does_not_exist", timeout=20)
    r_wrongrole = requests.post(
        f"{base_url}/api/riders/{actors['riders'][0]['id']}/location",
        json={"lat": 22.5, "lng": 77.3},
        headers=hdr(actors["customers"][0]["token"]),
        timeout=20,
    )
    r_badval = requests.post(
        f"{base_url}/api/riders/{actors['riders'][0]['id']}/location",
        json={"lat": 999.0, "lng": 77.3},
        headers=hdr(actors["riders"][0]["token"]),
        timeout=20,
    )
    if (
        r_noauth.status_code == 401
        and r_wrongrole.status_code == 403
        and r_badval.status_code == 400
        and all("error" in x.json() and "code" in x.json()["error"] and "message" in x.json()["error"] for x in (r_noauth, r_wrongrole, r_badval))
    ):
        pts += 4
    else:
        findings.append(f"API/Auth: status/error mismatch ({r_noauth.status_code}, {r_wrongrole.status_code}, {r_badval.status_code})")
    scores["API design and auth (10)"] = pts

    pts = 0
    c0, rest0, r0 = actors["customers"][0], actors["restaurants"][0], actors["riders"][0]
    idem_key = f"eval-idem-{uuid.uuid4().hex}"
    body = {"restaurant_id": rest0["id"], "items": [{"name": "Paneer Tikka", "price": 225, "quantity": 2}]}
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        resps = list(ex.map(lambda _: requests.post(f"{base_url}/api/orders", json=body, headers=hdr(c0["token"], {"Idempotency-Key": idem_key}), timeout=10), range(8)))
    ids = {r.json().get("id") for r in resps if r.status_code in (200, 201)}
    o_json = resps[0].json()
    if all(r.status_code in (200, 201) for r in resps) and len(ids) == 1 and {"id", "status", "total"}.issubset(o_json.keys()) and o_json["total"] == 450.0:
        pts += 5
    else:
        findings.append(f"State/Idem: duplicate or failed order creation: {[r.status_code for r in resps]}")
    oid = next(iter(ids))

    r_idem_diff = requests.post(
        f"{base_url}/api/orders",
        json={"restaurant_id": rest0["id"], "total": 999.0},
        headers=hdr(c0["token"], {"Idempotency-Key": idem_key}),
        timeout=20,
    )
    if r_idem_diff.status_code == 409:
        pts += 3
    else:
        findings.append(f"State/Idem: conflict returned {r_idem_diff.status_code}")

    t_unpaid_acc = requests.post(f"{base_url}/api/orders/{oid}/status", json={"status": "ACCEPTED"}, headers=hdr(rest0["token"]), timeout=20)
    t_skip_ready = requests.post(f"{base_url}/api/orders/{oid}/status", json={"status": "READY"}, headers=hdr(rest0["token"]), timeout=20)
    t_skip_deliv = requests.post(f"{base_url}/api/orders/{oid}/status", json={"status": "DELIVERED"}, headers=hdr(r0["token"]), timeout=20)
    if t_unpaid_acc.status_code == 409 and t_skip_ready.status_code == 409 and t_skip_deliv.status_code in (403, 409):
        pts += 4
    else:
        findings.append(f"State/Illegal: ({t_unpaid_acc.status_code}, {t_skip_ready.status_code}, {t_skip_deliv.status_code})")

    o_cancel = requests.post(f"{base_url}/api/orders", json={"restaurant_id": rest0["id"], "total": 100.0}, headers=hdr(c0["token"]), timeout=20).json()
    rc1 = requests.post(f"{base_url}/api/orders/{o_cancel['id']}/status", json={"status": "CANCELLED"}, headers=hdr(c0["token"]), timeout=20)
    rc2 = requests.post(f"{base_url}/api/orders/{o_cancel['id']}/status", json={"status": "ACCEPTED"}, headers=hdr(rest0["token"]), timeout=20)
    if rc1.status_code == 200 and rc1.json()["status"] == "CANCELLED" and rc2.status_code == 409:
        pts += 3
    else:
        findings.append("State/Cancel: cancellation lifecycle failed")
    scores["State machine and idempotency (15)"] = pts

    pts = 0
    w_bad_sig = pay(oid, 450.0, secret="forged_secret")
    w_no_sig = requests.post(f"{base_url}/api/payments/webhook", json={"id": "evt_x", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 450.0}}, timeout=20)
    w_stale = pay(oid, 450.0, ts=int(time.time()) - 900)
    if w_bad_sig.status_code == 401 and w_no_sig.status_code == 401 and w_stale.status_code == 401:
        pts += 5
    else:
        findings.append(f"Payment/Security: ({w_bad_sig.status_code}, {w_no_sig.status_code}, {w_stale.status_code})")

    evt_id = f"evt_eval_{uuid.uuid4().hex[:8]}"
    w_ok = pay(oid, 450.0, eid=evt_id)
    requests.post(f"{base_url}/api/orders/{oid}/status", json={"status": "READY"}, headers=hdr(rest0["token"]), timeout=20)
    w_dup = pay(oid, 450.0, eid=evt_id)
    if w_ok.status_code == 200 and w_ok.json().get("processed") is True and w_dup.status_code == 200 and w_dup.json().get("duplicate") is True and w_dup.json().get("order_status") == "READY":
        pts += 5
    else:
        findings.append(f"Payment/Idem: ok={w_ok.text}, dup={w_dup.text}")
    scores["Payment webhook (10)"] = pts

    pts = 0
    t_ping = time.time()
    for i in range(60):
        rp = requests.post(
            f"{base_url}/api/riders/{r0['id']}/location",
            json={"lat": 22.5355 + i * 0.0001, "lng": 77.3910 + i * 0.0001},
            headers=hdr(r0["token"]),
            timeout=20,
        )
        assert rp.status_code == 200
    ping_elapsed = time.time() - t_ping
    if ping_elapsed < 5.0:
        pts += 5
    else:
        findings.append(f"Locations: 60 pings took {ping_elapsed:.2f}s")

    loc_actors = requests.post(
        f"{base_url}/api/eval/actors",
        json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 24.1000, "lng": 78.1000}},
        timeout=10,
    ).json()
    off_r, on_r = loc_actors["riders"][0], loc_actors["riders"][1]
    loc_rest, loc_cust = loc_actors["restaurants"][0], loc_actors["customers"][0]
    requests.post(f"{base_url}/api/riders/{off_r['id']}/location", json={"lat": 24.1000, "lng": 78.1000, "timestamp": time.time() - 120.0}, headers=hdr(off_r["token"]), timeout=20)
    requests.post(f"{base_url}/api/riders/{on_r['id']}/location", json={"lat": 24.1080, "lng": 78.1080}, headers=hdr(on_r["token"]), timeout=20)
    o_loc = requests.post(f"{base_url}/api/orders", json={"restaurant_id": loc_rest["id"], "total": 200.0}, headers=hdr(loc_cust["token"]), timeout=20).json()
    pay(o_loc["id"], 200.0)
    requests.post(f"{base_url}/api/orders/{o_loc['id']}/status", json={"status": "READY"}, headers=hdr(loc_rest["token"]), timeout=20)
    got_online = False
    for _ in range(40):
        offs = requests.get(f"{base_url}/api/riders/{on_r['id']}/offers", headers=hdr(on_r["token"]), timeout=20).json()["offers"]
        if any(o["order_id"] == o_loc["id"] for o in offs):
            got_online = True
            break
        time.sleep(0.05)
    off_offs = requests.get(f"{base_url}/api/riders/{off_r['id']}/offers", headers=hdr(off_r["token"]), timeout=20).json()["offers"]
    if got_online and len(off_offs) == 0:
        pts += 5
    else:
        findings.append(f"Locations/Offline: got_online={got_online}, offline_offers={len(off_offs)}")
    scores["Location store (10)"] = pts

    pts = 0
    tr_actors = requests.post(
        f"{base_url}/api/eval/actors",
        json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 25.1000, "lng": 76.1000}},
        timeout=10,
    ).json()
    tr_r, tr_rest, tr_c = tr_actors["riders"][0], tr_actors["restaurants"][0], tr_actors["customers"][0]
    tr_o = requests.post(
        f"{base_url}/api/orders",
        json={"restaurant_id": tr_rest["id"], "total": 300.0, "delivery_location": {"lat": 25.1300, "lng": 76.1300}},
        headers=hdr(tr_c["token"]),
        timeout=20,
    ).json()
    pay(tr_o["id"], 300.0)
    requests.post(f"{base_url}/api/orders/{tr_o['id']}/status", json={"status": "READY"}, headers=hdr(tr_rest["token"]), timeout=20)

    tr_offer = None
    for _ in range(40):
        offs = requests.get(f"{base_url}/api/riders/{tr_r['id']}/offers", headers=hdr(tr_r["token"]), timeout=20).json()["offers"]
        if offs:
            tr_offer = offs[0]["offer_id"]
            break
        time.sleep(0.05)
    requests.post(f"{base_url}/api/riders/{tr_r['id']}/offers/{tr_offer}/accept", headers=hdr(tr_r["token"]), timeout=20)
    requests.post(f"{base_url}/api/orders/{tr_o['id']}/status", json={"status": "PICKED_UP"}, headers=hdr(tr_r["token"]), timeout=20)

    sse_events = []
    def _sse_reader():
        with requests.get(
            f"{base_url}/api/orders/{tr_o['id']}/track?max_events=4&timeout=6",
            headers={"Authorization": f"Bearer {tr_c['token']}"},
            stream=True,
            timeout=10,
        ) as resp:
            for line in resp.iter_lines(decode_unicode=True):
                if line and line.startswith("data: "):
                    sse_events.append(json.loads(line[6:]))

    sse_t = threading.Thread(target=_sse_reader)
    sse_t.start()
    time.sleep(0.35)
    requests.post(f"{base_url}/api/riders/{tr_r['id']}/location", json={"lat": 25.1100, "lng": 76.1100}, headers=hdr(tr_r["token"]), timeout=20)
    time.sleep(0.2)
    requests.post(f"{base_url}/api/riders/{tr_r['id']}/location", json={"lat": 25.1250, "lng": 76.1250}, headers=hdr(tr_r["token"]), timeout=20)
    time.sleep(0.2)
    requests.post(f"{base_url}/api/orders/{tr_o['id']}/status", json={"status": "DELIVERED"}, headers=hdr(tr_r["token"]), timeout=20)
    sse_t.join(timeout=8)

    loc_evts = [e for e in sse_events if e.get("event") == "location_update"]
    stat_evts = [e for e in sse_events if e.get("event") == "status_update"]
    if len(sse_events) >= 4 and len(loc_evts) >= 2 and loc_evts[0]["eta_seconds"] > loc_evts[1]["eta_seconds"] > 0 and any(e.get("status") == "DELIVERED" for e in stat_evts):
        pts += 15
    else:
        findings.append(f"Tracking/SSE: received {len(sse_events)} events: {sse_events}")
    scores["Realtime tracking and ETA (15)"] = pts

    pts = 0
    s1 = requests.post(f"{base_url}/api/support/ask", json={"order_id": tr_o["id"], "question": "Where is my order?"}, headers=hdr(tr_c["token"]), timeout=10)
    s2 = requests.post(f"{base_url}/api/support/ask", json={"order_id": o_loc["id"], "question": "Why is my order late?"}, headers=hdr(loc_cust["token"]), timeout=10)
    s3_404 = requests.post(f"{base_url}/api/support/ask", json={"order_id": "ord_nonexistent_999", "question": "Where is it?"}, headers=hdr(tr_c["token"]), timeout=20)
    if (
        s1.status_code == 200 and s1.json()["order_status"] == "DELIVERED" and "DELIVERED" in s1.json()["answer"] and len(s1.json().get("tool_calls", [])) >= 3
        and s2.status_code == 200 and s2.json()["order_status"] == "READY" and s2.json().get("delay_reason") in ("NO_RIDER_AVAILABLE", "RIDER_OFFER_TIMEOUTS")
        and s3_404.status_code == 404
    ):
        pts += 10
    else:
        findings.append(f"AI Support: s1={s1.status_code}, s2={s2.status_code}, s3={s3_404.status_code}")
    scores["AI support (10)"] = pts

    sim = run_simulation(
        base_url=base_url,
        num_riders=100,
        num_orders=300,
        num_restaurants=15,
        num_customers=60,
        rider_capacity=2,
        webhook_secret=webhook_secret,
        timeout_seconds=110.0,
    )
    pts = 0
    if sim["double_assigned_client"] == 0 and sim["double_assigned_server"] == 0:
        pts += 8
    else:
        findings.append(f"Dispatch: DOUBLE ASSIGNMENT! client={sim['double_assigned_client']}, server={sim['double_assigned_server']}")
    if sim["capacity_violations_server"] == 0 and sim["max_concurrent_orders_per_rider_observed"] <= 2:
        pts += 6
    else:
        findings.append(f"Dispatch: CAPACITY VIOLATION! max={sim['max_concurrent_orders_per_rider_observed']}")
    if sim["orders_delivered"] == 300 and sim["elapsed_seconds"] < 120.0:
        pts += 6
    else:
        findings.append(f"Dispatch: only {sim['orders_delivered']}/300 delivered in {sim['elapsed_seconds']}s")
    scores["Dispatch under concurrency (20)"] = pts

    root_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    required_files = ["README.md", "ARCHITECTURE.md", "Dockerfile", "docker-compose.yml", "tests/test_suite.py", "scripts/simulate.py"]
    missing = [f for f in required_files if not os.path.exists(os.path.join(root_dir, f))]
    pts = 10 if not missing else max(0, 10 - len(missing) * 2)
    if missing:
        findings.append(f"Engineering: missing files {missing}")
    scores["Engineering (10)"] = pts

    bonus_pts = 0
    if sim["batched_orders_server"] >= 1:
        bonus_pts += 10
    else:
        findings.append("Bonus/Batching: 0 batched orders observed during high load")

    sg_actors = requests.post(
        f"{base_url}/api/eval/actors",
        json={"riders": 0, "restaurants": 1, "customers": 3, "near": {"lat": 31.5000, "lng": 75.5000}},
        timeout=20,
    ).json()
    for c in sg_actors["customers"]:
        so = requests.post(f"{base_url}/api/orders", json={"restaurant_id": sg_actors["restaurants"][0]["id"], "total": 200.0}, headers=hdr(c["token"]), timeout=20).json()
        pay(so["id"], 200.0)
        requests.post(f"{base_url}/api/orders/{so['id']}/status", json={"status": "READY"}, headers=hdr(sg_actors["restaurants"][0]["token"]), timeout=20)
    sg_resp = requests.get(f"{base_url}/api/ops/surge?lat=31.5000&lng=75.5000", timeout=20).json()
    if sg_resp.get("surge_active") is True and sg_resp.get("surge_multiplier", 1.0) > 1.0 and sg_resp.get("recommended_radius_km", 0) > 5.0:
        bonus_pts += 10
    else:
        findings.append(f"Bonus/Surge: did not activate: {sg_resp}")

    rl_headers_present = "X-RateLimit-Limit" in r_badval.headers and "X-RateLimit-Remaining" in r_badval.headers
    rl_triggered_429 = False
    if check_rate_limit_429:
        for _ in range(80):
            rr = requests.post(
                f"{base_url}/api/support/ask",
                json={"order_id": tr_o["id"], "question": "ping"},
                headers=hdr(tr_c["token"]),
                timeout=20,
            )
            if rr.status_code == 429 and "Retry-After" in rr.headers:
                rl_triggered_429 = True
                break
    if rl_headers_present and (rl_triggered_429 or not check_rate_limit_429):
        bonus_pts += 10
    else:
        findings.append(f"Bonus/RateLimit: headers={rl_headers_present}, triggered_429={rl_triggered_429}")
    scores["Bonus features (+30)"] = bonus_pts

    total_core = sum(v for k, v in scores.items() if not k.startswith("Bonus"))
    total_all = sum(scores.values())
    return {
        "scores": scores,
        "core_score": total_core,
        "bonus_score": bonus_pts,
        "total_score": total_all,
        "max_possible": 130,
        "findings": findings,
        "health": health,
        "simulation_summary": sim,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tomato Round 2 Automated Evaluator")
    parser.add_argument("--base-url", default=os.getenv("BASE_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--webhook-secret", default=os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test"))
    args = parser.parse_args()
    report = evaluate_live_server(args.base_url, webhook_secret=args.webhook_secret)
    print(json.dumps(report, indent=2))
    if report["total_score"] < 130 or report["findings"]:
        sys.exit(1)
