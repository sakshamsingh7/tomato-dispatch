"""
End-to-End Integration & Concurrency Race Test Suite (G1)
Runs directly against your live Docker Compose or deployed Tomato server
(PostgreSQL 16 + Redis 7).

Usage:
    python tests/test_suite.py
    BASE_URL=https://your-live-app.up.railway.app python tests/test_suite.py
"""

import concurrent.futures
import hashlib
import hmac
import json
import os
import threading
import time
import unittest
import uuid

import requests as _requests
from requests.adapters import HTTPAdapter as _HTTPAdapter
requests = _requests.Session()
_adapter = _HTTPAdapter(pool_connections=32, pool_maxsize=32)
requests.mount("https://", _adapter)
requests.mount("http://", _adapter)

BASE_URL = os.getenv("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")


def sign_webhook(secret: str, body_bytes: bytes, ts: int = None) -> str:
    t = int(time.time()) if ts is None else int(ts)
    sig = hmac.new(secret.encode("utf-8"), f"{t}.".encode("utf-8") + body_bytes, hashlib.sha256).hexdigest()
    return f"t={t},v1={sig}"


class TomatoIntegrationTestSuite(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.base = BASE_URL
        try:
            r = requests.get(f"{cls.base}/health", timeout=20)
            r.raise_for_status()
            cls.health = r.json()
        except Exception as exc:
            raise RuntimeError(
                f"Cannot reach Tomato server at {cls.base}/health. "
                f"Start it first with `docker compose up --build` (error: {exc})"
            ) from exc

    def _headers(self, token: str, extra: dict = None) -> dict:
        h = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        if extra:
            h.update(extra)
        return h

    def _pay_order(self, order_id: str, amount: float, event_id: str = None, ts: int = None, secret: str = WEBHOOK_SECRET):
        payload = {
            "id": event_id or f"evt_{uuid.uuid4().hex[:12]}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": amount},
        }
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        sig = sign_webhook(secret, raw, ts=ts)
        return requests.post(
            f"{self.base}/api/payments/webhook",
            data=raw,
            headers={"Content-Type": "application/json", "X-Signature": sig},
            timeout=10,
        )

    def test_m1_auth_roles_validation_docs_and_consistent_errors(self):
        self.assertEqual(self.health["database"], "postgresql")
        self.assertEqual(self.health["cache"], "redis")
        self.assertTrue(self.health["database_ok"])
        self.assertTrue(self.health["redis_ok"])

        r_docs = requests.get(f"{self.base}/docs", timeout=20)
        self.assertEqual(r_docs.status_code, 200)
        self.assertIn("SwaggerUIBundle", r_docs.text)

        r_spec = requests.get(f"{self.base}/openapi.json", timeout=20)
        self.assertEqual(r_spec.status_code, 200)
        spec = r_spec.json()
        self.assertIn("/api/orders", spec["paths"])
        self.assertIn("/api/payments/webhook", spec["paths"])

        email = f"alice_{uuid.uuid4().hex[:8]}@test.com"
        r_reg = requests.post(
            f"{self.base}/api/auth/register",
            json={"email": email, "password": "secret123", "role": "customer", "name": "Alice"},
            timeout=20,
        )
        self.assertEqual(r_reg.status_code, 201)
        cust_token = r_reg.json()["token"]

        r_login = requests.post(
            f"{self.base}/api/auth/login",
            json={"email": email, "password": "secret123"},
            timeout=20,
        )
        self.assertEqual(r_login.status_code, 200)

        r_unauth = requests.post(f"{self.base}/api/orders", json={"restaurant_id": "x", "total": 100}, timeout=20)
        self.assertEqual(r_unauth.status_code, 401)
        self.assertIn("error", r_unauth.json())
        self.assertIn("code", r_unauth.json()["error"])
        self.assertIn("message", r_unauth.json()["error"])

        r_forb = requests.post(
            f"{self.base}/api/riders/r1/location",
            json={"lat": 28.5, "lng": 77.3},
            headers=self._headers(cust_token),
            timeout=20,
        )
        self.assertEqual(r_forb.status_code, 403)
        self.assertEqual(r_forb.json()["error"]["code"], "FORBIDDEN_ROLE")

        r_bad = requests.post(
            f"{self.base}/api/orders",
            json={"restaurant_id": "", "total": -50},
            headers=self._headers(cust_token),
            timeout=20,
        )
        self.assertEqual(r_bad.status_code, 400)
        self.assertEqual(r_bad.json()["error"]["code"], "VALIDATION_ERROR")

    def test_m2_idempotency_and_state_machine_rules(self):
        actors = requests.post(
            f"{self.base}/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.1000, "lng": 77.1000}, "rider_capacity": 2},
            timeout=10,
        ).json()
        cust = actors["customers"][0]
        rest = actors["restaurants"][0]
        rider = actors["riders"][0]

        idem_key = f"idem-{uuid.uuid4().hex}"
        body = {"restaurant_id": rest["id"], "items": [{"name": "Biryani", "price": 250, "quantity": 2}]}

        def _create():
            return requests.post(
                f"{self.base}/api/orders",
                json=body,
                headers=self._headers(cust["token"], {"Idempotency-Key": idem_key}),
                timeout=10,
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            results = list(ex.map(lambda _: _create(), range(10)))

        for r in results:
            self.assertEqual(r.status_code, 201, msg=r.text)
        order_ids = {r.json()["id"] for r in results}
        self.assertEqual(len(order_ids), 1)
        order_id = next(iter(order_ids))
        self.assertEqual(results[0].json()["total"], 500.0)
        self.assertEqual(results[0].json()["status"], "PLACED")

        r_conflict = requests.post(
            f"{self.base}/api/orders",
            json={"restaurant_id": rest["id"], "total": 999},
            headers=self._headers(cust["token"], {"Idempotency-Key": idem_key}),
            timeout=20,
        )
        self.assertEqual(r_conflict.status_code, 409)
        self.assertEqual(r_conflict.json()["error"]["code"], "IDEMPOTENCY_CONFLICT")

        r_acc_unpaid = requests.post(
            f"{self.base}/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=self._headers(rest["token"]),
            timeout=20,
        )
        self.assertEqual(r_acc_unpaid.status_code, 409)
        self.assertEqual(r_acc_unpaid.json()["error"]["code"], "PAYMENT_REQUIRED")

        r_jump = requests.post(
            f"{self.base}/api/orders/{order_id}/status",
            json={"status": "DELIVERED"},
            headers=self._headers(rest["token"]),
            timeout=20,
        )
        self.assertEqual(r_jump.status_code, 409)

        r_pay = self._pay_order(order_id, 500.0)
        self.assertEqual(r_pay.status_code, 200)
        self.assertEqual(r_pay.json()["order_status"], "ACCEPTED")

        r_acc2 = requests.post(
            f"{self.base}/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=self._headers(rest["token"]),
            timeout=20,
        )
        self.assertEqual(r_acc2.status_code, 200)

        r_ready = requests.post(
            f"{self.base}/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=self._headers(rest["token"]),
            timeout=20,
        )
        self.assertEqual(r_ready.status_code, 200)

        r_cust_cancel = requests.post(
            f"{self.base}/api/orders/{order_id}/status",
            json={"status": "CANCELLED"},
            headers=self._headers(cust["token"]),
            timeout=20,
        )
        self.assertEqual(r_cust_cancel.status_code, 409)

        offer_id = None
        for _ in range(40):
            offers = requests.get(f"{self.base}/api/riders/{rider['id']}/offers", headers=self._headers(rider["token"]), timeout=20).json()["offers"]
            if offers:
                offer_id = offers[0]["offer_id"]
                break
            time.sleep(0.05)
        self.assertIsNotNone(offer_id)

        r_accept = requests.post(
            f"{self.base}/api/riders/{rider['id']}/offers/{offer_id}/accept",
            headers=self._headers(rider["token"]),
            timeout=20,
        )
        self.assertEqual(r_accept.status_code, 200)

        r_pick = requests.post(
            f"{self.base}/api/orders/{order_id}/status",
            json={"status": "PICKED_UP"},
            headers=self._headers(rider["token"]),
            timeout=20,
        )
        self.assertEqual(r_pick.status_code, 200)

        r_cancel_picked = requests.post(
            f"{self.base}/api/orders/{order_id}/status",
            json={"status": "CANCELLED"},
            headers=self._headers(rest["token"]),
            timeout=20,
        )
        self.assertEqual(r_cancel_picked.status_code, 409)

        r_deliv = requests.post(
            f"{self.base}/api/orders/{order_id}/status",
            json={"status": "DELIVERED"},
            headers=self._headers(rider["token"]),
            timeout=20,
        )
        self.assertEqual(r_deliv.status_code, 200)
        r_after = requests.post(
            f"{self.base}/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=self._headers(rest["token"]),
            timeout=20,
        )
        self.assertEqual(r_after.status_code, 409)

    def test_m6_payment_webhook_security_and_parallel_replay(self):
        actors = requests.post(
            f"{self.base}/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 13.1000, "lng": 78.1000}},
            timeout=10,
        ).json()
        order = requests.post(
            f"{self.base}/api/orders",
            json={"restaurant_id": actors["restaurants"][0]["id"], "total": 320.0},
            headers=self._headers(actors["customers"][0]["token"], {"Idempotency-Key": f"pay-{uuid.uuid4().hex}"}),
            timeout=20,
        ).json()

        r_forged = self._pay_order(order["id"], 320.0, secret="wrong_secret")
        self.assertEqual(r_forged.status_code, 401)

        r_stale = self._pay_order(order["id"], 320.0, ts=int(time.time()) - 600)
        self.assertEqual(r_stale.status_code, 401)
        self.assertEqual(r_stale.json()["error"]["code"], "WEBHOOK_TIMESTAMP_EXPIRED")

        evt_id = f"evt_unique_{uuid.uuid4().hex[:10]}"
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            wh_resps = list(ex.map(lambda _: self._pay_order(order["id"], 320.0, event_id=evt_id), range(8)))
        for r in wh_resps:
            self.assertEqual(r.status_code, 200, msg=r.text)
        processed_cnt = sum(1 for r in wh_resps if r.json()["processed"] is True)
        dup_cnt = sum(1 for r in wh_resps if r.json()["duplicate"] is True)
        self.assertEqual(processed_cnt, 1)
        self.assertEqual(dup_cnt, 7)

        requests.post(
            f"{self.base}/api/orders/{order['id']}/status",
            json={"status": "READY"},
            headers=self._headers(actors["restaurants"][0]["token"]),
            timeout=20,
        )
        r_dup = self._pay_order(order["id"], 320.0, event_id=evt_id)
        self.assertEqual(r_dup.status_code, 200)
        self.assertTrue(r_dup.json()["duplicate"])
        self.assertEqual(r_dup.json()["order_status"], "READY")

    def test_m3_offline_rider_excluded_from_dispatch(self):
        actors = requests.post(
            f"{self.base}/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 14.2000, "lng": 79.2000}},
            timeout=10,
        ).json()
        r1, r2 = actors["riders"][0], actors["riders"][1]
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]

        stale_ts = time.time() - (float(self.health.get("rider_offline_seconds", 60)) + 30.0)
        requests.post(
            f"{self.base}/api/riders/{r1['id']}/location",
            json={"lat": 14.2000, "lng": 79.2000, "timestamp": stale_ts},
            headers=self._headers(r1["token"]),
            timeout=20,
        )
        requests.post(
            f"{self.base}/api/riders/{r2['id']}/location",
            json={"lat": 14.2100, "lng": 79.2100},
            headers=self._headers(r2["token"]),
            timeout=20,
        )

        order = requests.post(
            f"{self.base}/api/orders",
            json={"restaurant_id": rest["id"], "total": 200.0},
            headers=self._headers(cust["token"]),
            timeout=20,
        ).json()
        self._pay_order(order["id"], 200.0)
        requests.post(f"{self.base}/api/orders/{order['id']}/status", json={"status": "READY"}, headers=self._headers(rest["token"]), timeout=20)

        got_r2 = False
        for _ in range(40):
            o2 = requests.get(f"{self.base}/api/riders/{r2['id']}/offers", headers=self._headers(r2["token"]), timeout=20).json()["offers"]
            if o2:
                got_r2 = True
                break
            time.sleep(0.05)
        o1 = requests.get(f"{self.base}/api/riders/{r1['id']}/offers", headers=self._headers(r1["token"]), timeout=20).json()["offers"]
        self.assertTrue(got_r2)
        self.assertEqual(len(o1), 0)

    def test_m4_offer_timeout_reroute_and_late_accept_rejected(self):
        offer_ttl = float(self.health.get("offer_ttl_seconds", 30))
        actors = requests.post(
            f"{self.base}/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 15.3000, "lng": 74.3000}},
            timeout=10,
        ).json()
        r1, r2 = actors["riders"][0], actors["riders"][1]
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]

        requests.post(f"{self.base}/api/riders/{r1['id']}/location", json={"lat": 15.3001, "lng": 74.3001}, headers=self._headers(r1["token"]), timeout=20)
        requests.post(f"{self.base}/api/riders/{r2['id']}/location", json={"lat": 15.3100, "lng": 74.3100}, headers=self._headers(r2["token"]), timeout=20)

        order = requests.post(f"{self.base}/api/orders", json={"restaurant_id": rest["id"], "total": 180.0}, headers=self._headers(cust["token"]), timeout=20).json()
        self._pay_order(order["id"], 180.0)
        requests.post(f"{self.base}/api/orders/{order['id']}/status", json={"status": "READY"}, headers=self._headers(rest["token"]), timeout=20)

        r1_offer = None
        for _ in range(40):
            offers = requests.get(f"{self.base}/api/riders/{r1['id']}/offers", headers=self._headers(r1["token"]), timeout=20).json()["offers"]
            if offers:
                r1_offer = offers[0]["offer_id"]
                break
            time.sleep(0.05)
        self.assertIsNotNone(r1_offer)

        deadline = time.time() + offer_ttl + 1.2
        while time.time() < deadline:
            time.sleep(min(4.0, max(0.1, deadline - time.time())))
            requests.post(f"{self.base}/api/riders/{r1['id']}/location", json={"lat": 15.3001, "lng": 74.3001}, headers=self._headers(r1["token"]), timeout=20)
            requests.post(f"{self.base}/api/riders/{r2['id']}/location", json={"lat": 15.3100, "lng": 74.3100}, headers=self._headers(r2["token"]), timeout=20)

        r_late = requests.post(
            f"{self.base}/api/riders/{r1['id']}/offers/{r1_offer}/accept",
            headers=self._headers(r1["token"]),
            timeout=20,
        )
        self.assertEqual(r_late.status_code, 409)
        self.assertEqual(r_late.json()["error"]["code"], "OFFER_EXPIRED")

        r2_offer = None
        for _ in range(40):
            offers = requests.get(f"{self.base}/api/riders/{r2['id']}/offers", headers=self._headers(r2["token"]), timeout=20).json()["offers"]
            if offers:
                r2_offer = offers[0]["offer_id"]
                break
            time.sleep(0.05)
        self.assertIsNotNone(r2_offer)
        r_acc = requests.post(f"{self.base}/api/riders/{r2['id']}/offers/{r2_offer}/accept", headers=self._headers(r2["token"]), timeout=20)
        self.assertEqual(r_acc.status_code, 200)
        self.assertEqual(r_acc.json()["order"]["rider_id"], r2["id"])

    def test_g1_parallel_accept_race_and_capacity_enforcement(self):
        actors = requests.post(
            f"{self.base}/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 3, "near": {"lat": 16.4000, "lng": 75.4000}, "rider_capacity": 2},
            timeout=10,
        ).json()
        rider = actors["riders"][0]
        rest = actors["restaurants"][0]
        custs = actors["customers"]

        for c in custs:
            o = requests.post(f"{self.base}/api/orders", json={"restaurant_id": rest["id"], "total": 150.0}, headers=self._headers(c["token"]), timeout=20).json()
            self._pay_order(o["id"], 150.0)
            requests.post(f"{self.base}/api/orders/{o['id']}/status", json={"status": "READY"}, headers=self._headers(rest["token"]), timeout=20)

        first_offer = None
        for _ in range(40):
            offers = requests.get(f"{self.base}/api/riders/{rider['id']}/offers", headers=self._headers(rider["token"]), timeout=20).json()["offers"]
            if offers:
                first_offer = offers[0]["offer_id"]
                break
            time.sleep(0.05)
        self.assertIsNotNone(first_offer)

        def _try_accept(oid):
            return requests.post(f"{self.base}/api/riders/{rider['id']}/offers/{oid}/accept", headers=self._headers(rider["token"]), timeout=10).status_code

        with concurrent.futures.ThreadPoolExecutor(max_workers=15) as ex:
            codes = list(ex.map(lambda _: _try_accept(first_offer), range(15)))

        self.assertEqual(codes.count(200), 1)
        self.assertEqual(codes.count(409), 14)

        second_offer = None
        for _ in range(40):
            offers = requests.get(f"{self.base}/api/riders/{rider['id']}/offers", headers=self._headers(rider["token"]), timeout=20).json()["offers"]
            if offers:
                second_offer = offers[0]
                break
            time.sleep(0.05)
        self.assertIsNotNone(second_offer)
        self.assertIsNotNone(second_offer.get("batched_with_order_id"))
        r2_acc = requests.post(f"{self.base}/api/riders/{rider['id']}/offers/{second_offer['offer_id']}/accept", headers=self._headers(rider["token"]), timeout=20)
        self.assertEqual(r2_acc.status_code, 200)

        time.sleep(0.5)
        offers_at_cap = requests.get(f"{self.base}/api/riders/{rider['id']}/offers", headers=self._headers(rider["token"]), timeout=20).json()["offers"]
        self.assertEqual(len(offers_at_cap), 0)
        metrics = requests.get(f"{self.base}/api/ops/metrics", timeout=20).json()
        self.assertEqual(metrics["double_assigned_orders"], 0)
        self.assertEqual(metrics["rider_capacity_violations"], 0)
        self.assertGreaterEqual(metrics["batched_orders"], 1)

    def test_m5_sse_live_tracking_and_m7_ai_support(self):
        actors = requests.post(
            f"{self.base}/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 17.5000, "lng": 76.5000}},
            timeout=10,
        ).json()
        rider = actors["riders"][0]
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]

        order = requests.post(
            f"{self.base}/api/orders",
            json={"restaurant_id": rest["id"], "total": 400.0, "delivery_location": {"lat": 17.5300, "lng": 76.5300}},
            headers=self._headers(cust["token"]),
            timeout=20,
        ).json()
        self._pay_order(order["id"], 400.0)
        requests.post(f"{self.base}/api/orders/{order['id']}/status", json={"status": "READY"}, headers=self._headers(rest["token"]), timeout=20)

        offer_id = None
        for _ in range(40):
            offers = requests.get(f"{self.base}/api/riders/{rider['id']}/offers", headers=self._headers(rider["token"]), timeout=20).json()["offers"]
            if offers:
                offer_id = offers[0]["offer_id"]
                break
            time.sleep(0.05)
        requests.post(f"{self.base}/api/riders/{rider['id']}/offers/{offer_id}/accept", headers=self._headers(rider["token"]), timeout=20)
        requests.post(f"{self.base}/api/orders/{order['id']}/status", json={"status": "PICKED_UP"}, headers=self._headers(rider["token"]), timeout=20)

        received_events = []

        def _consume_sse():
            with requests.get(
                f"{self.base}/api/orders/{order['id']}/track?max_events=3&timeout=6",
                headers={"Authorization": f"Bearer {cust['token']}"},
                stream=True,
                timeout=10,
            ) as resp:
                self.assertEqual(resp.status_code, 200)
                for line in resp.iter_lines(decode_unicode=True):
                    if line and line.startswith("data: "):
                        received_events.append(json.loads(line[6:]))

        t = threading.Thread(target=_consume_sse)
        t.start()
        time.sleep(0.35)

        requests.post(f"{self.base}/api/riders/{rider['id']}/location", json={"lat": 17.5100, "lng": 76.5100}, headers=self._headers(rider["token"]), timeout=20)
        time.sleep(0.2)
        requests.post(f"{self.base}/api/riders/{rider['id']}/location", json={"lat": 17.5250, "lng": 76.5250}, headers=self._headers(rider["token"]), timeout=20)
        t.join(timeout=8)

        self.assertGreaterEqual(len(received_events), 3)
        self.assertEqual(received_events[0]["event"], "snapshot")
        self.assertEqual(received_events[1]["event"], "location_update")
        self.assertEqual(received_events[2]["event"], "location_update")
        self.assertGreater(received_events[1]["eta_seconds"], received_events[2]["eta_seconds"])

        r_sup = requests.post(
            f"{self.base}/api/support/ask",
            json={"order_id": order["id"], "question": "Where is my order and why is it late?"},
            headers=self._headers(cust["token"]),
            timeout=10,
        )
        self.assertEqual(r_sup.status_code, 200)
        sup = r_sup.json()
        self.assertEqual(sup["order_status"], "PICKED_UP")
        self.assertIn("PICKED_UP", sup["answer"])
        self.assertTrue(sup["grounded"])
        self.assertGreaterEqual(len(sup["tool_calls"]), 4)
        self.assertIn("delay_reason", sup)


if __name__ == "__main__":
    unittest.main(verbosity=2)
