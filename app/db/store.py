import json
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Dict, List, Optional, Tuple

import psycopg2
import psycopg2.extras
import psycopg2.pool

from app.errors import bad_request, conflict, forbidden, not_found


def _now() -> float:
    return time.time()


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


class SemaphoreThreadedConnectionPool(psycopg2.pool.ThreadedConnectionPool):
    """
    Production PostgreSQL connection pool wrapped with a Semaphore so high-concurrency bursts
    wait cleanly for an available connection instead of raising psycopg2.pool.PoolError.
    """

    def __init__(self, minconn: int, maxconn: int, *args, **kwargs):
        self._semaphore = threading.Semaphore(maxconn)
        super().__init__(minconn, maxconn, *args, **kwargs)

    def getconn(self, key=None):
        self._semaphore.acquire()
        try:
            return super().getconn(key=key)
        except Exception:
            self._semaphore.release()
            raise

    def putconn(self, conn=None, key=None, close: bool = False):
        try:
            super().putconn(conn, key=key, close=close)
        finally:
            self._semaphore.release()


class DataStore:
    """
    Transactional PostgreSQL repository enforcing hard DB-level invariants:
      1. riders CHECK (active_orders >= 0 AND active_orders <= capacity)
      2. dispatch_offers partial UNIQUE INDEX on (order_id) WHERE status = 'ACCEPTED'
      3. idempotency_records UNIQUE (customer_id, idempotency_key) + pg_advisory_xact_lock
      4. processed_webhooks PRIMARY KEY (event_id) + pg_advisory_xact_lock
      5. Canonical SELECT ... FOR UPDATE lock ordering (riders -> orders -> dispatch_offers)
    """

    def __init__(
        self,
        database_url: str,
        min_conn: int = 4,
        max_conn: int = 32,
        connect_retries: int = 15,
    ):
        if not database_url or not (
            database_url.startswith("postgres://") or database_url.startswith("postgresql://")
        ):
            raise ValueError(
                "DATABASE_URL must be a PostgreSQL connection URI (postgresql://user:pass@host:5432/db)"
            )
        self.database_url = database_url
        self._pg_pool: Optional[SemaphoreThreadedConnectionPool] = None

        last_err: Optional[Exception] = None
        for attempt in range(max(1, connect_retries)):
            try:
                self._pg_pool = SemaphoreThreadedConnectionPool(
                    min_conn,
                    max_conn,
                    dsn=self.database_url,
                    connect_timeout=5,
                )
                with self._transaction(write=False) as cur:
                    cur.execute("SELECT 1")
                last_err = None
                break
            except Exception as exc:
                last_err = exc
                if self._pg_pool is not None:
                    try:
                        self._pg_pool.closeall()
                    except Exception:
                        pass
                    self._pg_pool = None
                if attempt < connect_retries - 1:
                    time.sleep(1.0)
        if last_err is not None:
            raise RuntimeError(f"Failed to connect to PostgreSQL: {last_err}") from last_err

        self._create_schema()

    def close(self) -> None:
        if self._pg_pool is not None:
            try:
                self._pg_pool.closeall()
            except Exception:
                pass

    def ping(self) -> bool:
        with self._transaction(write=False) as cur:
            cur.execute("SELECT 1")
            return cur.fetchone() is not None

    @contextmanager
    def _transaction(self, write: bool = True):
        conn = self._pg_pool.getconn()
        broken = False
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                yield cur
            if write:
                conn.commit()
            else:
                conn.rollback()
        except psycopg2.InterfaceError:
            broken = True
            raise
        except psycopg2.OperationalError:
            broken = True
            raise
        except Exception:
            try:
                conn.rollback()
            except Exception:
                broken = True
            raise
        finally:
            self._pg_pool.putconn(conn, close=broken)

    def _fetchone(self, cur) -> Optional[Dict[str, Any]]:
        row = cur.fetchone()
        return dict(row) if row is not None else None

    def _fetchall(self, cur) -> List[Dict[str, Any]]:
        return [dict(r) for r in cur.fetchall()]

    def _create_schema(self) -> None:
        ddl = [
            """
            CREATE TABLE IF NOT EXISTS users (
                id TEXT PRIMARY KEY,
                email TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                role TEXT NOT NULL,
                name TEXT,
                lat DOUBLE PRECISION,
                lng DOUBLE PRECISION,
                created_at DOUBLE PRECISION NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS riders (
                id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                capacity INTEGER NOT NULL DEFAULT 2 CHECK (capacity >= 1),
                active_orders INTEGER NOT NULL DEFAULT 0 CHECK (active_orders >= 0 AND active_orders <= capacity),
                is_online INTEGER NOT NULL DEFAULT 1,
                last_lat DOUBLE PRECISION,
                last_lng DOUBLE PRECISION,
                last_seen_at DOUBLE PRECISION,
                created_at DOUBLE PRECISION NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS restaurants (
                id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                name TEXT NOT NULL,
                lat DOUBLE PRECISION NOT NULL,
                lng DOUBLE PRECISION NOT NULL,
                created_at DOUBLE PRECISION NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS orders (
                id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                restaurant_id TEXT NOT NULL,
                rider_id TEXT,
                status TEXT NOT NULL,
                payment_status TEXT NOT NULL DEFAULT 'PENDING',
                total DOUBLE PRECISION NOT NULL,
                items_json TEXT NOT NULL,
                pickup_lat DOUBLE PRECISION NOT NULL,
                pickup_lng DOUBLE PRECISION NOT NULL,
                delivery_lat DOUBLE PRECISION NOT NULL,
                delivery_lng DOUBLE PRECISION NOT NULL,
                delivery_address TEXT,
                notes TEXT,
                surge_multiplier DOUBLE PRECISION NOT NULL DEFAULT 1.0,
                batched_with_order_id TEXT,
                assigned_at DOUBLE PRECISION,
                ready_at DOUBLE PRECISION,
                picked_up_at DOUBLE PRECISION,
                delivered_at DOUBLE PRECISION,
                cancelled_at DOUBLE PRECISION,
                created_at DOUBLE PRECISION NOT NULL,
                updated_at DOUBLE PRECISION NOT NULL
            )
            """,
            "CREATE INDEX IF NOT EXISTS idx_orders_status_rider ON orders (status, rider_id)",
            "CREATE INDEX IF NOT EXISTS idx_orders_ready_unassigned ON orders (pickup_lat, pickup_lng) WHERE status = 'READY' AND rider_id IS NULL",
            "CREATE INDEX IF NOT EXISTS idx_orders_rider_status ON orders (rider_id, status)",
            "CREATE INDEX IF NOT EXISTS idx_riders_online_active ON riders (is_online, active_orders, capacity)",
            """
            CREATE TABLE IF NOT EXISTS idempotency_records (
                id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                request_hash TEXT NOT NULL,
                order_id TEXT NOT NULL,
                status_code INTEGER NOT NULL,
                created_at DOUBLE PRECISION NOT NULL,
                UNIQUE (customer_id, idempotency_key)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS dispatch_offers (
                id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                rider_id TEXT NOT NULL,
                status TEXT NOT NULL,
                distance_km DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                surge_multiplier DOUBLE PRECISION NOT NULL DEFAULT 1.0,
                batched_with_order_id TEXT,
                attempt_number INTEGER NOT NULL DEFAULT 1,
                created_at DOUBLE PRECISION NOT NULL,
                expires_at DOUBLE PRECISION NOT NULL,
                responded_at DOUBLE PRECISION
            )
            """,
            "CREATE UNIQUE INDEX IF NOT EXISTS uq_accepted_offer_per_order ON dispatch_offers (order_id) WHERE status = 'ACCEPTED'",
            "CREATE INDEX IF NOT EXISTS idx_offers_rider_status ON dispatch_offers (rider_id, status, expires_at)",
            "CREATE INDEX IF NOT EXISTS idx_offers_order_status ON dispatch_offers (order_id, status)",
            "CREATE INDEX IF NOT EXISTS idx_offers_status_expires ON dispatch_offers (status, expires_at)",
            """
            CREATE TABLE IF NOT EXISTS order_excluded_riders (
                order_id TEXT NOT NULL,
                rider_id TEXT NOT NULL,
                reason TEXT NOT NULL,
                created_at DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (order_id, rider_id)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS processed_webhooks (
                event_id TEXT PRIMARY KEY,
                event_type TEXT NOT NULL,
                order_id TEXT,
                processed_at DOUBLE PRECISION NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS order_events (
                id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                actor_id TEXT,
                actor_role TEXT,
                details_json TEXT,
                created_at DOUBLE PRECISION NOT NULL
            )
            """,
            "CREATE INDEX IF NOT EXISTS idx_order_events_order ON order_events (order_id, created_at)",
        ]
        with self._transaction(write=True) as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtext('tomato_schema_bootstrap'))")
            for stmt in ddl:
                cur.execute(stmt)

    def _serialize_order(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": row["id"],
            "status": row["status"],
            "total": round(float(row["total"]), 2),
            "payment_status": row["payment_status"],
            "customer_id": row["customer_id"],
            "restaurant_id": row["restaurant_id"],
            "rider_id": row["rider_id"],
            "items": json.loads(row["items_json"]) if row.get("items_json") else [],
            "pickup_location": {"lat": float(row["pickup_lat"]), "lng": float(row["pickup_lng"])},
            "delivery_location": {
                "lat": float(row["delivery_lat"]),
                "lng": float(row["delivery_lng"]),
                "address": row.get("delivery_address"),
            },
            "notes": row.get("notes"),
            "surge_multiplier": round(float(row.get("surge_multiplier") or 1.0), 2),
            "batched_with_order_id": row.get("batched_with_order_id"),
            "assigned_at": row.get("assigned_at"),
            "ready_at": row.get("ready_at"),
            "picked_up_at": row.get("picked_up_at"),
            "delivered_at": row.get("delivered_at"),
            "cancelled_at": row.get("cancelled_at"),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _log_event_in_tx(
        self,
        cur,
        order_id: str,
        event_type: str,
        actor_id: Optional[str] = None,
        actor_role: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
        ts: Optional[float] = None,
    ) -> None:
        cur.execute(
            "INSERT INTO order_events (id, order_id, event_type, actor_id, actor_role, details_json, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (_new_id("evt"), order_id, event_type, actor_id, actor_role, json.dumps(details or {}), ts or _now()),
        )

    def create_user(
        self,
        email: str,
        password_hash: str,
        role: str,
        name: Optional[str] = None,
        lat: Optional[float] = None,
        lng: Optional[float] = None,
        capacity: int = 2,
        user_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        now = _now()
        uid = user_id or _new_id(role[:3])
        with self._transaction(write=True) as cur:
            cur.execute("SELECT id FROM users WHERE email = %s", (email,))
            if cur.fetchone():
                raise conflict(f"User with email '{email}' already exists", code="EMAIL_EXISTS")
            cur.execute(
                "INSERT INTO users (id, email, password_hash, role, name, lat, lng, created_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                (uid, email, password_hash, role, name or uid, lat, lng, now),
            )
            if role == "rider":
                cur.execute(
                    "INSERT INTO riders (id, user_id, capacity, active_orders, is_online, last_lat, last_lng, last_seen_at, created_at) "
                    "VALUES (%s, %s, %s, 0, 1, %s, %s, %s, %s)",
                    (uid, uid, capacity, lat, lng, now if lat is not None else None, now),
                )
            elif role == "restaurant":
                rlat = lat if lat is not None else 28.5355
                rlng = lng if lng is not None else 77.3910
                cur.execute(
                    "INSERT INTO restaurants (id, user_id, name, lat, lng, created_at) "
                    "VALUES (%s, %s, %s, %s, %s, %s)",
                    (uid, uid, name or f"Restaurant {uid}", rlat, rlng, now),
                )
        return {"id": uid, "email": email, "role": role, "name": name or uid, "lat": lat, "lng": lng, "capacity": capacity}

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        with self._transaction(write=False) as cur:
            cur.execute("SELECT * FROM users WHERE email = %s", (email,))
            return self._fetchone(cur)

    def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
        with self._transaction(write=False) as cur:
            cur.execute("SELECT * FROM users WHERE id = %s", (user_id,))
            return self._fetchone(cur)

    def get_restaurant(self, restaurant_id: str) -> Optional[Dict[str, Any]]:
        with self._transaction(write=False) as cur:
            cur.execute("SELECT * FROM restaurants WHERE id = %s", (restaurant_id,))
            return self._fetchone(cur)

    def get_rider(self, rider_id: str) -> Optional[Dict[str, Any]]:
        with self._transaction(write=False) as cur:
            cur.execute("SELECT * FROM riders WHERE id = %s", (rider_id,))
            return self._fetchone(cur)

    def get_riders_by_ids(self, rider_ids: List[str]) -> Dict[str, Dict[str, Any]]:
        if not rider_ids:
            return {}
        with self._transaction(write=False) as cur:
            cur.execute("SELECT * FROM riders WHERE id = ANY(%s)", (rider_ids,))
            rows = self._fetchall(cur)
        return {r["id"]: r for r in rows}

    def set_riders_offline(self, rider_ids: List[str]) -> None:
        if not rider_ids:
            return
        with self._transaction(write=True) as cur:
            cur.execute("UPDATE riders SET is_online = 0 WHERE id = ANY(%s)", (rider_ids,))

    def mark_rider_online_snapshot(self, rider_id: str, lat: float, lng: float, ts: float) -> None:
        with self._transaction(write=True) as cur:
            cur.execute(
                "UPDATE riders SET is_online = 1, last_lat = %s, last_lng = %s, last_seen_at = %s WHERE id = %s",
                (lat, lng, ts, rider_id),
            )

    def create_order_idempotent(
        self,
        customer_id: str,
        restaurant_id: str,
        items: List[Dict[str, Any]],
        total: float,
        pickup_lat: float,
        pickup_lng: float,
        delivery_lat: float,
        delivery_lng: float,
        delivery_address: Optional[str],
        notes: Optional[str],
        surge_multiplier: float,
        idempotency_key: Optional[str],
        request_hash: str,
    ) -> Tuple[Dict[str, Any], bool]:
        now = _now()
        with self._transaction(write=True) as cur:
            if idempotency_key is not None:
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtext(%s))",
                    (f"idem:{customer_id}:{idempotency_key}",),
                )
                cur.execute(
                    "SELECT request_hash, order_id FROM idempotency_records "
                    "WHERE customer_id = %s AND idempotency_key = %s",
                    (customer_id, idempotency_key),
                )
                existing = self._fetchone(cur)
                if existing:
                    if existing["request_hash"] != request_hash:
                        raise conflict(
                            "Idempotency-Key was already used with a different request payload",
                            code="IDEMPOTENCY_CONFLICT",
                        )
                    cur.execute("SELECT * FROM orders WHERE id = %s", (existing["order_id"],))
                    row = self._fetchone(cur)
                    return self._serialize_order(row), True

            order_id = _new_id("ord")
            cur.execute(
                "INSERT INTO orders ("
                "id, customer_id, restaurant_id, rider_id, status, payment_status, total, items_json, "
                "pickup_lat, pickup_lng, delivery_lat, delivery_lng, delivery_address, notes, "
                "surge_multiplier, created_at, updated_at"
                ") VALUES (%s, %s, %s, NULL, 'PLACED', 'PENDING', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    order_id,
                    customer_id,
                    restaurant_id,
                    total,
                    json.dumps(items),
                    pickup_lat,
                    pickup_lng,
                    delivery_lat,
                    delivery_lng,
                    delivery_address,
                    notes,
                    surge_multiplier,
                    now,
                    now,
                ),
            )
            if idempotency_key is not None:
                cur.execute(
                    "INSERT INTO idempotency_records (id, customer_id, idempotency_key, request_hash, order_id, status_code, created_at) "
                    "VALUES (%s, %s, %s, %s, %s, 201, %s)",
                    (_new_id("idem"), customer_id, idempotency_key, request_hash, order_id, now),
                )
            self._log_event_in_tx(
                cur,
                order_id,
                "ORDER_PLACED",
                actor_id=customer_id,
                actor_role="customer",
                details={"total": total, "restaurant_id": restaurant_id, "surge_multiplier": surge_multiplier},
                ts=now,
            )
            cur.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
            row = self._fetchone(cur)
            return self._serialize_order(row), False

    def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        with self._transaction(write=False) as cur:
            cur.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
            row = self._fetchone(cur)
            return self._serialize_order(row) if row else None

    def get_active_orders_for_rider(self, rider_id: str) -> List[Dict[str, Any]]:
        with self._transaction(write=False) as cur:
            cur.execute(
                "SELECT * FROM orders WHERE rider_id = %s AND status IN ('READY', 'PICKED_UP') ORDER BY assigned_at ASC",
                (rider_id,),
            )
            return [self._serialize_order(r) for r in self._fetchall(cur)]

    def get_active_orders_for_riders(self, rider_ids: List[str]) -> Dict[str, List[Dict[str, Any]]]:
        if not rider_ids:
            return {}
        with self._transaction(write=False) as cur:
            cur.execute(
                "SELECT * FROM orders WHERE rider_id = ANY(%s) AND status IN ('READY', 'PICKED_UP') "
                "ORDER BY rider_id ASC, assigned_at ASC",
                (rider_ids,),
            )
            grouped: Dict[str, List[Dict[str, Any]]] = {}
            for r in self._fetchall(cur):
                grouped.setdefault(r["rider_id"], []).append(self._serialize_order(r))
            return grouped

    def get_pending_offer_orders_for_rider(self, rider_id: str, now: float) -> List[Dict[str, Any]]:
        with self._transaction(write=False) as cur:
            cur.execute(
                "SELECT ord.* FROM dispatch_offers o "
                "JOIN orders ord ON ord.id = o.order_id "
                "WHERE o.rider_id = %s AND o.status = 'PENDING' AND o.expires_at > %s "
                "ORDER BY o.created_at ASC",
                (rider_id, now),
            )
            return [self._serialize_order(r) for r in self._fetchall(cur)]

    def get_pending_offer_orders_for_riders(
        self, rider_ids: List[str], now: float
    ) -> Dict[str, List[Dict[str, Any]]]:
        if not rider_ids:
            return {}
        with self._transaction(write=False) as cur:
            cur.execute(
                "SELECT o.rider_id AS offer_rider_id, ord.* FROM dispatch_offers o "
                "JOIN orders ord ON ord.id = o.order_id "
                "WHERE o.rider_id = ANY(%s) AND o.status = 'PENDING' AND o.expires_at > %s "
                "ORDER BY o.rider_id ASC, o.created_at ASC",
                (rider_ids, now),
            )
            grouped: Dict[str, List[Dict[str, Any]]] = {}
            for r in self._fetchall(cur):
                rid = r.pop("offer_rider_id")
                grouped.setdefault(rid, []).append(self._serialize_order(r))
            return grouped

    def get_unassigned_ready_order_coords(self) -> List[Tuple[float, float]]:
        with self._transaction(write=False) as cur:
            cur.execute("SELECT pickup_lat, pickup_lng FROM orders WHERE status = 'READY' AND rider_id IS NULL")
            return [(float(r["pickup_lat"]), float(r["pickup_lng"])) for r in self._fetchall(cur)]

    def get_order_events(self, order_id: str) -> List[Dict[str, Any]]:
        with self._transaction(write=False) as cur:
            cur.execute(
                "SELECT * FROM order_events WHERE order_id = %s ORDER BY created_at ASC",
                (order_id,),
            )
            rows = self._fetchall(cur)
        for r in rows:
            r["details"] = json.loads(r.pop("details_json") or "{}")
        return rows

    def transition_order_status(
        self,
        order_id: str,
        target_status: str,
        actor_id: str,
        actor_role: str,
        reason: Optional[str] = None,
    ) -> Tuple[Dict[str, Any], Optional[str], bool]:
        now = _now()
        released_rider: Optional[str] = None
        should_enqueue_dispatch = False

        with self._transaction(write=True) as cur:
            cur.execute("SELECT rider_id FROM orders WHERE id = %s", (order_id,))
            peek = self._fetchone(cur)
            if not peek:
                raise not_found(f"Order '{order_id}' not found", code="ORDER_NOT_FOUND")
            if target_status in ("DELIVERED", "CANCELLED") and peek["rider_id"]:
                cur.execute("SELECT id FROM riders WHERE id = %s FOR UPDATE", (peek["rider_id"],))

            cur.execute("SELECT * FROM orders WHERE id = %s FOR UPDATE", (order_id,))
            row = self._fetchone(cur)
            if not row:
                raise not_found(f"Order '{order_id}' not found", code="ORDER_NOT_FOUND")

            current = row["status"]
            payment_status = row["payment_status"]
            assigned_rider = row["rider_id"]

            if actor_role == "customer" and row["customer_id"] != actor_id:
                raise forbidden("Customers can only modify their own orders", code="FORBIDDEN_ORDER_ACCESS")
            if actor_role == "restaurant" and row["restaurant_id"] != actor_id:
                raise forbidden("Restaurants can only modify orders placed with them", code="FORBIDDEN_ORDER_ACCESS")
            if actor_role == "rider" and assigned_rider != actor_id:
                raise forbidden("Only the assigned rider can update this order", code="FORBIDDEN_ORDER_ACCESS")

            if current in ("DELIVERED", "CANCELLED"):
                raise conflict(
                    f"Order is in terminal state '{current}' and cannot transition to '{target_status}'",
                    code="ILLEGAL_STATE_TRANSITION",
                )

            if current == "ACCEPTED" and target_status == "ACCEPTED" and payment_status == "PAID":
                if actor_role not in ("restaurant", "admin"):
                    raise forbidden("Only restaurant or admin can accept orders", code="FORBIDDEN_ROLE")
                self._log_event_in_tx(
                    cur, order_id, "RESTAURANT_ACCEPT_CONFIRMED", actor_id, actor_role, {"reason": reason}, ts=now
                )
                return self._serialize_order(row), None, False

            allowed_next = {
                "PLACED": {"ACCEPTED", "CANCELLED"},
                "ACCEPTED": {"READY", "CANCELLED"},
                "READY": {"PICKED_UP", "CANCELLED"},
                "PICKED_UP": {"DELIVERED"},
            }
            if target_status not in allowed_next.get(current, set()):
                raise conflict(
                    f"Illegal order state transition: '{current}' -> '{target_status}'",
                    code="ILLEGAL_STATE_TRANSITION",
                )

            if target_status == "ACCEPTED":
                if actor_role not in ("restaurant", "admin"):
                    raise forbidden("Only restaurant or admin can accept orders", code="FORBIDDEN_ROLE")
                if payment_status != "PAID":
                    raise conflict("Order cannot be accepted before payment succeeds", code="PAYMENT_REQUIRED")

            elif target_status == "READY":
                if actor_role not in ("restaurant", "admin"):
                    raise forbidden("Only restaurant or admin can mark an order READY", code="FORBIDDEN_ROLE")
                if payment_status != "PAID":
                    raise conflict("Order must be paid before marking READY", code="PAYMENT_REQUIRED")
                should_enqueue_dispatch = True

            elif target_status == "PICKED_UP":
                if actor_role not in ("rider", "admin"):
                    raise forbidden("Only the assigned rider or admin can mark an order PICKED_UP", code="FORBIDDEN_ROLE")
                if not assigned_rider:
                    raise conflict("Cannot mark PICKED_UP before a rider is assigned", code="NO_RIDER_ASSIGNED")

            elif target_status == "DELIVERED":
                if actor_role not in ("rider", "admin"):
                    raise forbidden("Only the assigned rider or admin can mark an order DELIVERED", code="FORBIDDEN_ROLE")
                if not assigned_rider:
                    raise conflict("Cannot mark DELIVERED without an assigned rider", code="NO_RIDER_ASSIGNED")

            elif target_status == "CANCELLED":
                if current == "READY" and actor_role == "customer":
                    raise conflict("Customers cannot cancel an order once food is READY", code="CANCELLATION_NOT_ALLOWED")
                if actor_role == "rider":
                    raise forbidden("Riders cannot cancel orders directly", code="FORBIDDEN_ROLE")

            ts_col = {
                "READY": "ready_at",
                "PICKED_UP": "picked_up_at",
                "DELIVERED": "delivered_at",
                "CANCELLED": "cancelled_at",
            }.get(target_status)

            if ts_col:
                cur.execute(
                    f"UPDATE orders SET status = %s, {ts_col} = %s, updated_at = %s WHERE id = %s",
                    (target_status, now, now, order_id),
                )
            else:
                cur.execute(
                    "UPDATE orders SET status = %s, updated_at = %s WHERE id = %s",
                    (target_status, now, order_id),
                )

            if target_status in ("DELIVERED", "CANCELLED") and assigned_rider:
                cur.execute(
                    "UPDATE riders SET active_orders = GREATEST(active_orders - 1, 0) WHERE id = %s",
                    (assigned_rider,),
                )
                released_rider = assigned_rider

            if target_status == "CANCELLED":
                cur.execute(
                    "UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = %s "
                    "WHERE order_id = %s AND status = 'PENDING'",
                    (now, order_id),
                )

            self._log_event_in_tx(
                cur,
                order_id,
                f"STATUS_{target_status}",
                actor_id=actor_id,
                actor_role=actor_role,
                details={"from": current, "to": target_status, "reason": reason},
                ts=now,
            )
            cur.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
            updated = self._serialize_order(self._fetchone(cur))
            return updated, released_rider, should_enqueue_dispatch

    def process_payment_webhook(
        self,
        event_id: str,
        event_type: str,
        order_id: str,
        amount: Optional[float],
    ) -> Dict[str, Any]:
        now = _now()
        with self._transaction(write=True) as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"webhook:{event_id}",))

            cur.execute("SELECT event_id, order_id FROM processed_webhooks WHERE event_id = %s", (event_id,))
            if cur.fetchone():
                cur.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
                existing_order = self._fetchone(cur)
                return {
                    "received": True,
                    "processed": False,
                    "duplicate": True,
                    "event_id": event_id,
                    "order_id": order_id,
                    "order_status": existing_order["status"] if existing_order else None,
                    "payment_status": existing_order["payment_status"] if existing_order else None,
                }

            cur.execute("SELECT * FROM orders WHERE id = %s FOR UPDATE", (order_id,))
            order_row = self._fetchone(cur)
            if not order_row:
                raise not_found(f"Order '{order_id}' not found for payment webhook", code="ORDER_NOT_FOUND")

            if amount is not None and abs(float(amount) - float(order_row["total"])) > 0.01:
                raise bad_request(
                    f"Payment amount {amount} does not match order total {order_row['total']}",
                    code="PAYMENT_AMOUNT_MISMATCH",
                )

            cur.execute(
                "INSERT INTO processed_webhooks (event_id, event_type, order_id, processed_at) "
                "VALUES (%s, %s, %s, %s)",
                (event_id, event_type, order_id, now),
            )

            new_status = order_row["status"]
            new_payment_status = order_row["payment_status"]

            if event_type == "payment.succeeded":
                new_payment_status = "PAID"
                if order_row["status"] == "PLACED":
                    new_status = "ACCEPTED"
                cur.execute(
                    "UPDATE orders SET payment_status = %s, status = %s, updated_at = %s WHERE id = %s",
                    (new_payment_status, new_status, now, order_id),
                )
                self._log_event_in_tx(
                    cur,
                    order_id,
                    "PAYMENT_SUCCEEDED",
                    actor_id=event_id,
                    actor_role="payment_provider",
                    details={"amount": amount if amount is not None else order_row["total"], "new_status": new_status},
                    ts=now,
                )
                if new_status == "ACCEPTED" and order_row["status"] == "PLACED":
                    self._log_event_in_tx(
                        cur,
                        order_id,
                        "STATUS_ACCEPTED",
                        actor_id=event_id,
                        actor_role="payment_provider",
                        details={"from": "PLACED", "to": "ACCEPTED", "reason": "payment.succeeded"},
                        ts=now,
                    )
            elif event_type == "payment.failed":
                if order_row["payment_status"] != "PAID":
                    new_payment_status = "FAILED"
                    cur.execute(
                        "UPDATE orders SET payment_status = %s, updated_at = %s WHERE id = %s",
                        (new_payment_status, now, order_id),
                    )
                self._log_event_in_tx(
                    cur,
                    order_id,
                    "PAYMENT_FAILED",
                    actor_id=event_id,
                    actor_role="payment_provider",
                    details={"amount": amount},
                    ts=now,
                )
            else:
                self._log_event_in_tx(
                    cur,
                    order_id,
                    f"WEBHOOK_{event_type.upper()}",
                    actor_id=event_id,
                    actor_role="payment_provider",
                    details={"event_type": event_type},
                    ts=now,
                )

            return {
                "received": True,
                "processed": True,
                "duplicate": False,
                "event_id": event_id,
                "order_id": order_id,
                "order_status": new_status,
                "payment_status": new_payment_status,
            }

    def get_excluded_rider_ids(self, order_id: str) -> List[str]:
        with self._transaction(write=False) as cur:
            cur.execute("SELECT rider_id FROM order_excluded_riders WHERE order_id = %s", (order_id,))
            return [r["rider_id"] for r in self._fetchall(cur)]

    def clear_excluded_riders(self, order_id: str) -> None:
        with self._transaction(write=True) as cur:
            cur.execute("DELETE FROM order_excluded_riders WHERE order_id = %s", (order_id,))

    def get_pending_offer_counts_by_rider(self, rider_ids: List[str], now: float) -> Dict[str, int]:
        if not rider_ids:
            return {}
        with self._transaction(write=False) as cur:
            cur.execute(
                "SELECT rider_id, COUNT(*) AS cnt FROM dispatch_offers "
                "WHERE status = 'PENDING' AND expires_at > %s AND rider_id = ANY(%s) GROUP BY rider_id",
                (now, rider_ids),
            )
            return {r["rider_id"]: int(r["cnt"]) for r in self._fetchall(cur)}

    def create_dispatch_offer_if_eligible(
        self,
        order_id: str,
        rider_id: str,
        distance_km: float,
        ttl_seconds: float,
        surge_multiplier: float = 1.0,
        batched_with_order_id: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        now = _now()
        expires_at = now + ttl_seconds

        with self._transaction(write=True) as cur:
            cur.execute("SELECT * FROM riders WHERE id = %s FOR UPDATE", (rider_id,))
            rider = self._fetchone(cur)
            if not rider or int(rider["active_orders"]) >= int(rider["capacity"]):
                return None

            cur.execute(
                "SELECT COUNT(*) AS cnt FROM dispatch_offers "
                "WHERE rider_id = %s AND status = 'PENDING' AND expires_at > %s",
                (rider_id, now),
            )
            pending_cnt = int(self._fetchone(cur)["cnt"])
            if int(rider["active_orders"]) + pending_cnt >= int(rider["capacity"]):
                return None

            cur.execute("SELECT * FROM orders WHERE id = %s FOR UPDATE", (order_id,))
            order = self._fetchone(cur)
            if not order or order["status"] != "READY" or order["rider_id"] is not None:
                return None

            cur.execute(
                "SELECT id FROM dispatch_offers WHERE order_id = %s AND status = 'PENDING' AND expires_at > %s",
                (order_id, now),
            )
            if cur.fetchone():
                return None

            effective_batch_id = batched_with_order_id
            if effective_batch_id is None and int(rider["active_orders"]) >= 1:
                cur.execute(
                    "SELECT id FROM orders WHERE rider_id = %s AND status IN ('READY', 'PICKED_UP') "
                    "ORDER BY assigned_at ASC LIMIT 1",
                    (rider_id,),
                )
                act = self._fetchone(cur)
                if act:
                    effective_batch_id = act["id"]

            cur.execute("SELECT COUNT(*) AS cnt FROM dispatch_offers WHERE order_id = %s", (order_id,))
            attempt_no = int(self._fetchone(cur)["cnt"]) + 1

            offer_id = _new_id("off")
            cur.execute(
                "INSERT INTO dispatch_offers ("
                "id, order_id, rider_id, status, distance_km, surge_multiplier, batched_with_order_id, "
                "attempt_number, created_at, expires_at"
                ") VALUES (%s, %s, %s, 'PENDING', %s, %s, %s, %s, %s, %s)",
                (
                    offer_id,
                    order_id,
                    rider_id,
                    round(distance_km, 3),
                    surge_multiplier,
                    effective_batch_id,
                    attempt_no,
                    now,
                    expires_at,
                ),
            )
            self._log_event_in_tx(
                cur,
                order_id,
                "DISPATCH_OFFER_CREATED",
                actor_id="dispatch_worker",
                actor_role="system",
                details={
                    "offer_id": offer_id,
                    "rider_id": rider_id,
                    "distance_km": round(distance_km, 3),
                    "attempt": attempt_no,
                    "expires_at": expires_at,
                    "batched_with_order_id": effective_batch_id,
                    "surge_multiplier": surge_multiplier,
                },
                ts=now,
            )
            return {
                "offer_id": offer_id,
                "order_id": order_id,
                "rider_id": rider_id,
                "status": "PENDING",
                "distance_km": round(distance_km, 3),
                "surge_multiplier": surge_multiplier,
                "batched_with_order_id": effective_batch_id,
                "attempt_number": attempt_no,
                "created_at": now,
                "expires_at": expires_at,
            }

    def create_dispatch_offer_for_candidates(
        self,
        order_id: str,
        candidates: List[Tuple[str, float, Optional[str]]],
        ttl_seconds: float,
        surge_multiplier: float = 1.0,
    ) -> Tuple[Optional[Dict[str, Any]], str]:
        for rider_id, distance_km, batched_with_order_id in candidates:
            now = _now()
            expires_at = now + ttl_seconds
            with self._transaction(write=True) as cur:
                cur.execute("SELECT * FROM riders WHERE id = %s FOR UPDATE", (rider_id,))
                rider = self._fetchone(cur)
                if not rider or int(rider["active_orders"]) >= int(rider["capacity"]):
                    continue

                cur.execute(
                    "SELECT COUNT(*) AS cnt FROM dispatch_offers "
                    "WHERE rider_id = %s AND status = 'PENDING' AND expires_at > %s",
                    (rider_id, now),
                )
                pending_cnt = int(self._fetchone(cur)["cnt"])
                if int(rider["active_orders"]) + pending_cnt >= int(rider["capacity"]):
                    continue

                cur.execute("SELECT * FROM orders WHERE id = %s FOR UPDATE", (order_id,))
                order = self._fetchone(cur)
                if not order or order["status"] != "READY" or order["rider_id"] is not None:
                    return None, "order_unavailable"

                cur.execute(
                    "SELECT id FROM dispatch_offers WHERE order_id = %s AND status = 'PENDING' AND expires_at > %s",
                    (order_id, now),
                )
                if cur.fetchone():
                    return None, "order_unavailable"

                effective_batch_id = batched_with_order_id
                if effective_batch_id is None and int(rider["active_orders"]) >= 1:
                    cur.execute(
                        "SELECT id FROM orders WHERE rider_id = %s AND status IN ('READY', 'PICKED_UP') "
                        "ORDER BY assigned_at ASC LIMIT 1",
                        (rider_id,),
                    )
                    act = self._fetchone(cur)
                    if act:
                        effective_batch_id = act["id"]

                cur.execute("SELECT COUNT(*) AS cnt FROM dispatch_offers WHERE order_id = %s", (order_id,))
                attempt_no = int(self._fetchone(cur)["cnt"]) + 1

                offer_id = _new_id("off")
                cur.execute(
                    "INSERT INTO dispatch_offers ("
                    "id, order_id, rider_id, status, distance_km, surge_multiplier, batched_with_order_id, "
                    "attempt_number, created_at, expires_at"
                    ") VALUES (%s, %s, %s, 'PENDING', %s, %s, %s, %s, %s, %s)",
                    (
                        offer_id,
                        order_id,
                        rider_id,
                        round(distance_km, 3),
                        surge_multiplier,
                        effective_batch_id,
                        attempt_no,
                        now,
                        expires_at,
                    ),
                )
                self._log_event_in_tx(
                    cur,
                    order_id,
                    "DISPATCH_OFFER_CREATED",
                    actor_id="dispatch_worker",
                    actor_role="system",
                    details={
                        "offer_id": offer_id,
                        "rider_id": rider_id,
                        "distance_km": round(distance_km, 3),
                        "attempt": attempt_no,
                        "expires_at": expires_at,
                        "batched_with_order_id": effective_batch_id,
                        "surge_multiplier": surge_multiplier,
                    },
                    ts=now,
                )
                return {
                    "offer_id": offer_id,
                    "order_id": order_id,
                    "rider_id": rider_id,
                    "status": "PENDING",
                    "distance_km": round(distance_km, 3),
                    "surge_multiplier": surge_multiplier,
                    "batched_with_order_id": effective_batch_id,
                    "attempt_number": attempt_no,
                    "created_at": now,
                    "expires_at": expires_at,
                }, "created"
        return None, "no_eligible_rider"

    def get_rider_active_offers(self, rider_id: str) -> List[Dict[str, Any]]:
        now = _now()
        with self._transaction(write=False) as cur:
            cur.execute(
                "SELECT o.id AS offer_id, o.order_id, o.distance_km, o.surge_multiplier, "
                "o.batched_with_order_id, o.created_at, o.expires_at, "
                "ord.pickup_lat, ord.pickup_lng, ord.delivery_lat, ord.delivery_lng, ord.total "
                "FROM dispatch_offers o "
                "JOIN orders ord ON ord.id = o.order_id "
                "WHERE o.rider_id = %s AND o.status = 'PENDING' AND o.expires_at > %s "
                "AND ord.status = 'READY' AND ord.rider_id IS NULL "
                "ORDER BY o.created_at ASC",
                (rider_id, now),
            )
            rows = self._fetchall(cur)
            active_primary_id: Optional[str] = None
            if rows:
                cur.execute(
                    "SELECT id FROM orders WHERE rider_id = %s AND status IN ('READY', 'PICKED_UP') "
                    "ORDER BY assigned_at ASC LIMIT 1",
                    (rider_id,),
                )
                act = self._fetchone(cur)
                if act:
                    active_primary_id = act["id"]

        return [
            {
                "offer_id": r["offer_id"],
                "order_id": r["order_id"],
                "distance_km": r["distance_km"],
                "surge_multiplier": r["surge_multiplier"],
                "batched_with_order_id": r["batched_with_order_id"] or active_primary_id,
                "expires_at": r["expires_at"],
                "pickup_location": {"lat": r["pickup_lat"], "lng": r["pickup_lng"]},
                "delivery_location": {"lat": r["delivery_lat"], "lng": r["delivery_lng"]},
                "total": r["total"],
            }
            for r in rows
        ]

    def get_offers_for_order(self, order_id: str) -> List[Dict[str, Any]]:
        with self._transaction(write=False) as cur:
            cur.execute(
                "SELECT * FROM dispatch_offers WHERE order_id = %s ORDER BY created_at ASC",
                (order_id,),
            )
            return self._fetchall(cur)

    def expire_pending_offers_for_riders(self, rider_ids: List[str], now: Optional[float] = None) -> int:
        if not rider_ids:
            return 0
        ts = _now() if now is None else now
        with self._transaction(write=True) as cur:
            cur.execute(
                "UPDATE dispatch_offers SET expires_at = %s "
                "WHERE rider_id = ANY(%s) AND status = 'PENDING' AND expires_at > %s",
                (ts - 1.0, rider_ids, ts),
            )
            return cur.rowcount

    def expire_stale_offers(self, now: float) -> List[Tuple[str, str, str]]:
        expired: List[Tuple[str, str, str]] = []
        with self._transaction(write=True) as cur:
            cur.execute(
                "SELECT id, order_id, rider_id FROM dispatch_offers "
                "WHERE status = 'PENDING' AND expires_at <= %s FOR UPDATE SKIP LOCKED",
                (now,),
            )
            rows = self._fetchall(cur)
            for r in rows:
                cur.execute(
                    "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = %s "
                    "WHERE id = %s AND status = 'PENDING'",
                    (now, r["id"]),
                )
                if cur.rowcount == 1:
                    expired.append((r["id"], r["order_id"], r["rider_id"]))
                    cur.execute(
                        "INSERT INTO order_excluded_riders (order_id, rider_id, reason, created_at) "
                        "VALUES (%s, %s, 'TIMEOUT', %s) ON CONFLICT (order_id, rider_id) DO NOTHING",
                        (r["order_id"], r["rider_id"], now),
                    )
                    self._log_event_in_tx(
                        cur,
                        r["order_id"],
                        "DISPATCH_OFFER_EXPIRED",
                        actor_id="offer_sweeper",
                        actor_role="system",
                        details={"offer_id": r["id"], "rider_id": r["rider_id"]},
                        ts=now,
                    )
        return expired

    def accept_offer_atomic(self, rider_id: str, offer_id: str) -> Tuple[Optional[Dict[str, Any]], Optional[str], Optional[str]]:
        now = _now()

        with self._transaction(write=False) as cur:
            cur.execute("SELECT id, order_id, rider_id FROM dispatch_offers WHERE id = %s", (offer_id,))
            peek = self._fetchone(cur)
            if not peek:
                raise not_found(f"Offer '{offer_id}' not found", code="OFFER_NOT_FOUND")
            if peek["rider_id"] != rider_id:
                raise forbidden("Offer does not belong to this rider", code="OFFER_FORBIDDEN")
            target_order_id = peek["order_id"]

        expired_order_to_requeue: Optional[str] = None
        with self._transaction(write=True) as cur:
            cur.execute("SELECT * FROM riders WHERE id = %s FOR UPDATE", (rider_id,))
            rider = self._fetchone(cur)
            if not rider:
                raise not_found(f"Rider '{rider_id}' not found", code="RIDER_NOT_FOUND")

            cur.execute("SELECT * FROM orders WHERE id = %s FOR UPDATE", (target_order_id,))
            order = self._fetchone(cur)
            if not order:
                raise not_found(f"Order '{target_order_id}' not found", code="ORDER_NOT_FOUND")

            cur.execute("SELECT * FROM dispatch_offers WHERE id = %s FOR UPDATE", (offer_id,))
            offer = self._fetchone(cur)

            if offer["status"] == "EXPIRED":
                raise conflict("Offer has expired", code="OFFER_EXPIRED")
            if offer["status"] == "ACCEPTED":
                raise conflict("Offer was already accepted", code="OFFER_ALREADY_ACCEPTED")
            if offer["status"] != "PENDING":
                raise conflict(f"Offer is no longer pending (status={offer['status']})", code="OFFER_NOT_PENDING")

            if now >= float(offer["expires_at"]):
                cur.execute(
                    "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = %s "
                    "WHERE id = %s AND status = 'PENDING'",
                    (now, offer_id),
                )
                cur.execute(
                    "INSERT INTO order_excluded_riders (order_id, rider_id, reason, created_at) "
                    "VALUES (%s, %s, 'LATE_ACCEPT_EXPIRED', %s) ON CONFLICT (order_id, rider_id) DO NOTHING",
                    (target_order_id, rider_id, now),
                )
                self._log_event_in_tx(
                    cur,
                    target_order_id,
                    "OFFER_EXPIRED_ON_ACCEPT",
                    actor_id=rider_id,
                    actor_role="rider",
                    details={"offer_id": offer_id, "expired_at": offer["expires_at"], "attempted_at": now},
                    ts=now,
                )
                expired_order_to_requeue = target_order_id
            else:
                if order["status"] != "READY" or order["rider_id"] is not None:
                    cur.execute(
                        "UPDATE dispatch_offers SET status = 'SUPERSEDED', responded_at = %s "
                        "WHERE id = %s AND status = 'PENDING'",
                        (now, offer_id),
                    )
                    raise conflict(
                        "Order has already been assigned to another rider or is no longer READY",
                        code="ORDER_ALREADY_ASSIGNED",
                    )

                if int(rider["active_orders"]) >= int(rider["capacity"]):
                    raise conflict(
                        f"Rider is already at maximum capacity ({rider['capacity']})",
                        code="RIDER_AT_CAPACITY",
                    )

                resolved_batch_id: Optional[str] = None
                if int(rider["active_orders"]) >= 1:
                    resolved_batch_id = offer.get("batched_with_order_id")
                    if not resolved_batch_id:
                        cur.execute(
                            "SELECT id FROM orders WHERE rider_id = %s AND status IN ('READY', 'PICKED_UP') "
                            "ORDER BY assigned_at ASC LIMIT 1",
                            (rider_id,),
                        )
                        existing_active = self._fetchone(cur)
                        if existing_active:
                            resolved_batch_id = existing_active["id"]

                cur.execute(
                    "UPDATE dispatch_offers SET status = 'ACCEPTED', batched_with_order_id = %s, responded_at = %s "
                    "WHERE id = %s AND status = 'PENDING'",
                    (resolved_batch_id, now, offer_id),
                )
                if cur.rowcount != 1:
                    raise conflict("Offer could not be accepted concurrently", code="OFFER_RACE_CONFLICT")

                cur.execute(
                    "UPDATE dispatch_offers SET status = 'SUPERSEDED', responded_at = %s "
                    "WHERE order_id = %s AND id != %s AND status = 'PENDING'",
                    (now, target_order_id, offer_id),
                )

                cur.execute(
                    "UPDATE orders SET rider_id = %s, assigned_at = %s, batched_with_order_id = %s, "
                    "surge_multiplier = %s, updated_at = %s WHERE id = %s AND rider_id IS NULL",
                    (
                        rider_id,
                        now,
                        resolved_batch_id,
                        offer.get("surge_multiplier") or order["surge_multiplier"],
                        now,
                        target_order_id,
                    ),
                )
                if cur.rowcount != 1:
                    raise conflict("Order was concurrently assigned to another rider", code="ORDER_ALREADY_ASSIGNED")

                cur.execute(
                    "UPDATE riders SET active_orders = active_orders + 1 "
                    "WHERE id = %s AND active_orders < capacity",
                    (rider_id,),
                )
                if cur.rowcount != 1:
                    raise conflict("Rider reached capacity concurrently", code="RIDER_AT_CAPACITY")

                self._log_event_in_tx(
                    cur,
                    target_order_id,
                    "RIDER_ASSIGNED",
                    actor_id=rider_id,
                    actor_role="rider",
                    details={
                        "offer_id": offer_id,
                        "rider_id": rider_id,
                        "batched_with_order_id": resolved_batch_id,
                        "distance_km": offer.get("distance_km"),
                    },
                    ts=now,
                )
                cur.execute("SELECT * FROM orders WHERE id = %s", (target_order_id,))
                updated_order = self._serialize_order(self._fetchone(cur))
                return updated_order, None, None

        if expired_order_to_requeue:
            return None, expired_order_to_requeue, "OFFER_EXPIRED"
        raise conflict("Offer could not be processed", code="OFFER_CONFLICT")

    def reject_offer(self, rider_id: str, offer_id: str) -> str:
        now = _now()
        with self._transaction(write=True) as cur:
            cur.execute("SELECT * FROM dispatch_offers WHERE id = %s FOR UPDATE", (offer_id,))
            offer = self._fetchone(cur)
            if not offer:
                raise not_found(f"Offer '{offer_id}' not found", code="OFFER_NOT_FOUND")
            if offer["rider_id"] != rider_id:
                raise forbidden("Offer does not belong to this rider", code="OFFER_FORBIDDEN")
            if offer["status"] != "PENDING":
                raise conflict(f"Offer cannot be rejected (status={offer['status']})", code="OFFER_NOT_PENDING")
            cur.execute(
                "UPDATE dispatch_offers SET status = 'REJECTED', responded_at = %s WHERE id = %s",
                (now, offer_id),
            )
            cur.execute(
                "INSERT INTO order_excluded_riders (order_id, rider_id, reason, created_at) "
                "VALUES (%s, %s, 'REJECTED', %s) ON CONFLICT (order_id, rider_id) DO NOTHING",
                (offer["order_id"], rider_id, now),
            )
            self._log_event_in_tx(
                cur,
                offer["order_id"],
                "DISPATCH_OFFER_REJECTED",
                actor_id=rider_id,
                actor_role="rider",
                details={"offer_id": offer_id},
                ts=now,
            )
            return offer["order_id"]

    def get_system_metrics(self) -> Dict[str, Any]:
        with self._transaction(write=False) as cur:
            cur.execute("SELECT status, COUNT(*) AS cnt FROM orders GROUP BY status")
            order_counts = {r["status"]: int(r["cnt"]) for r in self._fetchall(cur)}

            cur.execute(
                "SELECT COUNT(*) AS cnt FROM ("
                "SELECT order_id FROM dispatch_offers WHERE status = 'ACCEPTED' GROUP BY order_id HAVING COUNT(*) > 1"
                ") t"
            )
            double_assigned = int(self._fetchone(cur)["cnt"])

            cur.execute("SELECT COUNT(*) AS cnt FROM riders WHERE active_orders > capacity")
            capacity_violations = int(self._fetchone(cur)["cnt"])

            cur.execute("SELECT COUNT(*) AS cnt FROM orders WHERE batched_with_order_id IS NOT NULL")
            batched_orders = int(self._fetchone(cur)["cnt"])

            cur.execute("SELECT COUNT(*) AS cnt FROM riders")
            total_riders = int(self._fetchone(cur)["cnt"])

            cur.execute("SELECT COUNT(*) AS cnt FROM riders WHERE active_orders < capacity AND is_online = 1")
            available_riders = int(self._fetchone(cur)["cnt"])

        return {
            "orders_by_status": order_counts,
            "double_assigned_orders": double_assigned,
            "rider_capacity_violations": capacity_violations,
            "batched_orders": batched_orders,
            "total_riders": total_riders,
            "available_online_riders": available_riders,
        }
