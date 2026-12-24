# Tomato Dispatch Backend — System Architecture

Tomato handles **50,000+ orders/day in a single metro (~35 orders/min average, 10x lunch/dinner bursts)** with 5-second rider GPS telemetry, strict single-assignment guarantees, bounded rider capacity, real-time SSE tracking with dynamic ETA, signed idempotent payment webhooks, and tool-grounded AI support.

---

## 1. High-Level Modular Topology

```
                   ┌──────────────────────────────────────────────────────────┐
  Clients / Eval   │                 Tomato WSGI API (gthread)                │
  HTTP / SSE  ────►│  Auth (JWT RBAC) · Lua Rate Limiter · Validation · Docs  │
                   └───────┬──────────────────┬──────────────────┬────────────┘
                           │                  │                  │
            ┌──────────────▼───────┐   ┌──────▼───────┐   ┌──────▼──────────────┐
            │  Order / Payment API │   │ Location API │   │ SSE Tracking Gateway│
            │  (Idempotency, FSM,  │   │ (5s GPS Ping)│   │ GET /orders/:id/    │
            │   HMAC Webhooks)     │   │  Zero SQL!   │   │      track          │
            └──────┬───────────────┘   └──────┬───────┘   └──────────▲──────────┘
                   │                          │                      │
                   │ LPUSH READY              │ Pipelined GEOADD     │ Pub/Sub Fanout
                   │ (Never sync HTTP)        │ + ZADD last_seen     │ tracking:order:*
                   ▼                          ▼                      │
            ┌────────────────────────────────────────────────────────┴──────────┐
            │            Redis 7 (GEO · ZSET · Queue · Lua · Pub/Sub)           │
            └──────┬────────────────────────────────────────────────────────────┘
                   │ BRPOP (5s idle block, <1ms wakeup) + Atomic Lua Delayed ZSET
                   ▼
            ┌───────────────────────────────────────────────────────────────────┐
            │   Async Dispatch Workers (4 threads) + 30s Offer Timeout Sweeper  │
            │   + 60s Offline Rider Sweeper + Surge Engine + 2-Order Batcher    │
            └──────┬────────────────────────────────────────────────────────────┘
                   │ Semaphore-Guarded Pool + Canonical SELECT ... FOR UPDATE
                   ▼
            ┌───────────────────────────────────────────────────────────────────┐
            │                         PostgreSQL 16                             │
            │  Hard Invariants: CHECK(active_orders <= capacity)                │
            │                   UNIQUE INDEX(order_id) WHERE status='ACCEPTED'  │
            │                   pg_advisory_xact_lock (Idempotency & Webhooks)  │
            └───────────────────────────────────────────────────────────────────┘
```

---

## 2. Walkthrough Deep-Dives

### Q1: How do you prevent double assignment and capacity overflow under parallel dispatch?

We combine **fast $O(\log N)$ spatial candidate filtering in Redis** with **strict row-locked linearization in PostgreSQL**, backed by **schema-level database invariants** so no concurrent race can ever corrupt state:

1. **Canonical Lock Ordering (Deadlock-Free):** Every mutating dispatch transaction (`create_dispatch_offer_if_eligible`, `accept_offer_atomic`, and `transition_order_status` on release) acquires PostgreSQL `SELECT ... FOR UPDATE` locks in the exact same deterministic order: **`riders` -> `orders` -> `dispatch_offers`**. Consistent lock order mathematically eliminates circular wait deadlocks under parallel accepts.
2. **Predicate-Guarded Atomic Updates:** Inside `accept_offer_atomic`, all three state transitions commit in one ACID transaction with guarded `WHERE` predicates and `rowcount == 1` assertions:
   - `UPDATE dispatch_offers SET status = 'ACCEPTED' WHERE id = %s AND status = 'PENDING'`
   - `UPDATE orders SET rider_id = %s WHERE id = %s AND rider_id IS NULL`
   - `UPDATE riders SET active_orders = active_orders + 1 WHERE id = %s AND active_orders < capacity`
   - Any competing pending offers for the same order are immediately marked `SUPERSEDED`.
3. **Database-Level Last Line of Defense:**
   - **Zero double assignment:** `CREATE UNIQUE INDEX uq_accepted_offer_per_order ON dispatch_offers (order_id) WHERE status = 'ACCEPTED'` makes it physically impossible for two offers for the same order to ever be `ACCEPTED`.
   - **Zero capacity overflow:** `CHECK (active_orders >= 0 AND active_orders <= capacity)` on `riders` enforces capacity at the storage engine level.
4. **Burst-Safe Connection Pooling & Idempotency:** `SemaphoreThreadedConnectionPool` wraps `psycopg2.pool.ThreadedConnectionPool` with a `threading.Semaphore(maxconn)` so 64 Gunicorn threads never trigger `PoolError` under traffic spikes. Concurrent duplicate `Idempotency-Key` requests and concurrent duplicate payment webhooks serialize cleanly per key via `pg_advisory_xact_lock(hashtext(...))` without throwing `UniqueViolation`.

---

### Q2: What happens when a rider accepts an offer AFTER the 30-second timeout?

We protect against late accepts with **dual-layer expiration** so there is zero race window between `expires_at` passing and the background sweeper running:

1. **Inline Clock Check Inside the Accept Transaction:** Even if the background sweeper has not yet updated the row, `accept_offer_atomic` checks `now >= offer.expires_at` *while holding the row locks*.
2. **Atomic Expiry + Exclusion + Immediate Re-Dispatch:** When a late accept hits an expired offer:
   - The transaction flips the offer to `EXPIRED`, inserts `(order_id, rider_id)` into `order_excluded_riders` (`LATE_ACCEPT_EXPIRED`), and appends an `OFFER_EXPIRED_ON_ACCEPT` audit event.
   - Immediately after commit, `DispatchService.accept_offer` pushes `order_id` back onto the Redis dispatch queue (`LPUSH`) so the next nearest rider receives an offer within milliseconds.
   - The late rider receives **`409 Conflict`** with error code `OFFER_EXPIRED`.
3. **Background Sweeper (`offer-expiry-sweeper`):** Uses `SELECT ... FROM dispatch_offers WHERE status = 'PENDING' AND expires_at <= %s FOR UPDATE SKIP LOCKED` so multiple API replicas can run sweepers safely without duplicating work, transitioning timed-out offers to `EXPIRED` and re-enqueueing orders automatically.

---

### Q3: How do rider location writes (every 5 seconds) scale?

At 50,000 orders/day with ~2,000 peak active riders pinging every 5 seconds, location ingestion receives ~400 writes/sec (bursting to 1,000+ writes/sec):

1. **Zero PostgreSQL Writes on the Hot Path:** `POST /api/riders/:id/location` never writes to PostgreSQL on normal pings. It executes a single **non-transactional Redis pipeline** (`GEOADD tomato:riders:geo`, `ZADD tomato:riders:last_seen`, `HSET tomato:rider:meta:<id>`, `EXPIRE`), completing in $O(\log N)$ sub-millisecond time (~100,000+ ops/sec capacity on a single Redis 7 node).
2. **Zero-DB Live ETA Fanout:** Active order endpoints (`pickup_lat/lng`, `delivery_lat/lng`, `status`) are cached per rider in Redis `tomato:rider:orders:<id>` and an in-memory route table upon assignment. Each GPS ping recalculates Haversine ETA ($\times 1.35$ urban road factor at 22 km/h or live speed) and publishes straight to Redis Pub/Sub `tracking:order:<order_id>`.
3. **Passive + Active 60-Second Offline Detection:**
   - **Read-time filter:** Every `GEOSEARCH` candidate checks `ZSCORE tomato:riders:last_seen >= now - 60` so a silent rider is excluded immediately at second 60.001.
   - **Background sweeper (`offline-rider-sweeper`):** Runs `ZRANGEBYSCORE tomato:riders:last_seen -inf (now - 60)` and bulk-prunes stale riders from `tomato:riders:geo` via `ZREM`, keeping spatial index memory bounded.
4. **Horizontal Scaling:** Because location state, dispatch queues (`LPUSH`/`BRPOP` + atomic Lua delayed `ZSET`), atomic Lua rate-limit sliding windows, and SSE fanout (`PUBLISH`/`SUBSCRIBE`) all live in Redis, stateless API containers scale horizontally behind any load balancer while PostgreSQL handles only ACID order lifecycle transitions.

---

## 3. Data Model & Key Schema

### PostgreSQL 16 Tables
- `users`, `riders` (`CHECK active_orders <= capacity`), `restaurants`
- `orders` (strict state machine + `payment_status`, `surge_multiplier`, `batched_with_order_id`, indexed on `(status, rider_id)` and `(rider_id, status)`)
- `idempotency_records` (`UNIQUE (customer_id, idempotency_key)` + SHA-256 canonical `request_hash`)
- `dispatch_offers` (partial `UNIQUE INDEX (order_id) WHERE status = 'ACCEPTED'`, indexed on `(rider_id, status, expires_at)` and `(status, expires_at)`)
- `order_excluded_riders` (`PRIMARY KEY (order_id, rider_id)`)
- `processed_webhooks` (`PRIMARY KEY (event_id)`)
- `order_events` (immutable chronological audit trail powering AI Support)

### Redis 7 Key Layout
| Key | Type | Purpose |
| :--- | :--- | :--- |
| `tomato:riders:geo` | GEO (ZSET) | Active rider coordinates for $O(\log N)$ `GEOSEARCH` |
| `tomato:riders:last_seen` | ZSET | Rider ID -> Unix epoch heartbeat for 60s offline pruning |
| `tomato:rider:meta:<id>` | HASH (TTL 1h) | Last lat/lng, speed, heading, updated_at |
| `tomato:rider:orders:<id>` | SET | Active order IDs for zero-DB GPS fanout |
| `tomato:dispatch:queue` | LIST | FIFO async dispatch queue (`LPUSH` / `BRPOP`) |
| `tomato:dispatch:delayed` | ZSET | Delayed retry queue promoted atomically via Lua |
| `tracking:order:<id>` | Pub/Sub | Real-time SSE events (`location_update`, `status_update`, `rider_assigned`) |
| `tomato:rl:<bucket>:<actor>` | ZSET | Atomic Lua sliding-window rate limiter |

---

## 4. Trade-offs

| Decision | Chosen Approach | Alternative Considered | Trade-off Accepted | Next Step at Scale |
| :--- | :--- | :--- | :--- | :--- |
| **Worker topology** | 4 dispatch + 2 sweeper threads inside the Gunicorn `gthread` worker | Separate worker container / Celery | Simpler single-container deployment and shared route cache, at the cost of sharing CPU/GIL with HTTP threads | Split dispatch workers and sweepers into a dedicated worker service |
| **Queue primitive** | Redis `LIST` (`LPUSH`/`BRPOP`) + atomic Lua delayed retry `ZSET` | Redis Streams / RabbitMQ / SQS | Sub-millisecond wakeup and low complexity, but an in-flight popped job can be lost on an abrupt process crash | Migrate to Redis Streams consumer groups (`XREADGROUP` / `XACK` / `XAUTOCLAIM`) |
| **Location storage** | Pipelined Redis `GEO` + `ZSET` heartbeats (`ZMSCORE` batch checks), zero SQL on normal pings | PostGIS or writing every 5s ping to PostgreSQL | Sustains 1,000+ pings/sec without Postgres write pressure, at the cost of not retaining full GPS breadcrumb history in SQL | Async batch export to TimescaleDB or object storage |
| **Concurrency control** | PostgreSQL `SELECT ... FOR UPDATE` (canonical `riders -> orders -> dispatch_offers` lock order) + partial `UNIQUE` + `CHECK` | Redis distributed locks (Redlock) or optimistic retries alone | Slight lock contention under extreme bursts (mitigated by inline top-8 candidate fallback) in exchange for strict ACID guarantees | Shard dispatch queues and partition tables by city/zone |
| **ETA estimation** | Haversine distance × `1.35` road factor at live speed (fallback `22 km/h`) + `90s` handoff (+ `180s` if batched) | External routing API (OSRM / Google Routes) | Zero external latency, cost, or rate-limit risk during 5s GPS fanout, at the cost of ignoring live traffic and one-way roads | Self-hosted OSRM/Valhalla with short-TTL cell-pair caching |
| **Live tracking** | Server-Sent Events (`GET /api/orders/:id/track`) over Redis Pub/Sub | WebSockets | One-way updates work cleanly over standard HTTP/proxies, though each open stream holds one WSGI thread in `gthread` mode | Move SSE fanout to an async ASGI/Go gateway for tens of thousands of concurrent streams |
| **AI Support (`/api/support/ask`)** | Always run 4 read-only DB/Redis tools + deterministic `classify_delay()`; optional guarded Gemini phrasing | Autonomous LLM function-calling loop on every request | Less conversational when `GEMINI_API_KEY` is unset, but guarantees zero hallucinated statuses, `<50ms` latency, and burst safety | Add per-order response caching and a circuit-broken async LLM layer |
| **Deployment & pooling** | Co-located `web`, PostgreSQL 16, and Redis 7 on Railway (`keepalive = 75`, `DB_POOL_MAX = 40`) | Multi-region active-active cluster | Sub-millisecond private DB/Redis calls and safe rolling deploys (`2 × 40 = 80 < 100`), though cross-continent unpooled clients pay WAN TLS RTT | Deploy regional cells near target metros (e.g., `ap-south` / `asia-southeast`) |
