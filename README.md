# Tomato — Real-Time Food Delivery Dispatch Backend

Production backend for **Tomato** (50,000+ orders/day in one city) built directly on **Python WSGI (Gunicorn gthread) + PostgreSQL 16 + Redis 7**: JWT RBAC, idempotent order creation (`pg_advisory_xact_lock` + `UNIQUE`), strict order state machine, high-frequency Redis GEO rider location ingestion with 60s offline detection, async Redis queue-driven dispatch with 30s offer timeouts and zero double assignment (`SELECT ... FOR UPDATE` + partial `UNIQUE` index + capacity `CHECK`), real-time SSE tracking via Redis Pub/Sub with dynamic ETA, signed HMAC payment webhooks, tool-grounded AI support, plus all three bonus features (**2-order route batching**, **surge-aware dispatch**, and **atomic Redis Lua sliding-window rate limiting**).

See [`ARCHITECTURE.md`](./ARCHITECTURE.md) for concurrency proofs, Redis key layouts, and deep dives into double-assignment prevention, post-timeout accepts, and location write scaling.

---

## Quick Start (Docker Compose — API + PostgreSQL 16 + Redis 7)

```bash
docker compose up --build
```
*(On Windows, you can also run `run.bat`.)*

- API base URL: `http://localhost:8000`
- Interactive OpenAPI Docs: `http://localhost:8000/docs`
- OpenAPI JSON: `http://localhost:8000/openapi.json`
- Health Check: `http://localhost:8000/health` (verifies live PostgreSQL + Redis connections)

To enable live Gemini natural-language answers on `/api/support/ask`:
```bash
export GEMINI_API_KEY="your_key"   # PowerShell: $env:GEMINI_API_KEY="your_key"
docker compose up --build
```

---

## API Contract & Required Endpoints

All error responses follow one consistent JSON envelope:
```json
{
  "error": {
    "code": "ILLEGAL_STATE_TRANSITION",
    "message": "Illegal order state transition: 'PLACED' -> 'READY'"
  }
}
```

### Auth & Eval Hooks
| Method | Path | Role | Description |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/auth/register` | Public | Register `customer`, `restaurant`, `rider`, or `admin` (returns JWT) |
| `POST` | `/api/auth/login` | Public | Authenticate and receive HS256 JWT |
| `POST` | `/api/eval/actors` | Flagged (`ENABLE_EVAL_HOOKS=true`) | Seed `riders`, `restaurants`, `customers` near `{lat, lng}` with `rider_capacity` and pre-warmed Redis GEO presence |

### Orders, State Machine & Payments
| Method | Path | Role | Description |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/orders` | `customer`, `admin` | Idempotent order creation via `Idempotency-Key` header (returns `id`, `status`, `total`, ETA) |
| `GET` | `/api/orders/:id` | Owner / Assigned / `admin` | Fetch order JSON + live rider coordinates + live ETA |
| `POST` | `/api/orders/:id/status` | Role-guarded | Transition `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` (+ cancellation rules). `READY` enqueues async dispatch in Redis. |
| `POST` | `/api/payments/webhook` | Signed (`X-Signature`) | Verifies `t=<unix>,v1=HMAC-SHA256(secret, "<t>.<raw body>")`, guards replay skew ($\le 300\text{s}$), deduplicates by `event.id`, marks order `PAID` + `ACCEPTED`. |

### Rider Locations & Async Dispatch
| Method | Path | Role | Description |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/riders/:id/location` | `rider`, `admin` | High-frequency 5s GPS ping -> pipelined Redis `GEOADD` + `ZADD` heartbeat + live SSE ETA fanout |
| `GET` | `/api/riders/:id/offers` | `rider`, `admin` | Returns `{"offers": [{"offer_id", "order_id", ...}]}` for active unexpired offers |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | `rider`, `admin` | Concurrency-safe atomic accept (`409` on expired, taken, or at capacity) |
| `POST` | `/api/riders/:id/offers/:offerId/reject` | `rider`, `admin` | Reject offer and immediately re-dispatch to next nearest rider |

### Real-Time Tracking (SSE) & AI Support
| Method | Path | Role | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/orders/:id/track` | Owner / Assigned / `admin` | **Server-Sent Events (`text/event-stream`)** backed by Redis Pub/Sub. Accepts `Authorization: Bearer <token>` or `?token=<jwt>`. Emits `snapshot` immediately on connect, then live `location_update`, `rider_assigned`, `status_update` events with recalculating `eta_seconds` / `eta_minutes` / `distance_remaining_km`, plus `: keepalive` heartbeats. Closes automatically on `DELIVERED` or `CANCELLED`. |
| `POST` | `/api/support/ask` | Owner / `admin` | Executes real read-only tools (`get_order_details`, `get_order_events`, `get_dispatch_status`, `get_live_tracking`), never invents status, and returns grounded customer answer + ops `delay_reason` classification. Uses Gemini (`GEMINI_API_KEY`) when configured with deterministic grounded fallback. |

### Bonus Observability Endpoints
| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/api/ops/surge?lat=..&lng=..` | Inspect live spatial surge multiplier, demand/supply ratio, and dynamic search radius |
| `GET` | `/api/ops/metrics` | Live invariant audit counters (`double_assigned_orders`, `rider_capacity_violations`, `batched_orders`, queue depth, GPS pings) |
| `GET` | `/docs` | Interactive Swagger UI OpenAPI 3.1 documentation |

---

## Testing & Load Simulation (Against Live Docker Stack)

With `docker compose up --build` running in terminal 1, run these in terminal 2 (`pip install requests` on host if needed, or run inside the container with `docker compose exec api python ...`):

### 1. Integration & Concurrency Race Test Suite (G1)
```bash
python tests/test_suite.py
```
Covers real PostgreSQL + Redis health, JWT RBAC, validation errors, 10-thread parallel `Idempotency-Key` race, 8-thread parallel duplicate webhook race, illegal transitions, forged/stale payment webhooks, 60s offline rider exclusion, 30s offer timeout rerouting + late accept `409 OFFER_EXPIRED`, 15-thread parallel offer accept race (`1x 200`, `14x 409`), capacity enforcement + route batching, live SSE tracking with decreasing ETA, and grounded AI support.

### 2. 100-Rider / 300-Order Concurrency Simulator (G2)
```bash
python scripts/simulate.py --base-url http://127.0.0.1:8000 --riders 100 --orders 300 --capacity 2
```

### 3. Full End-to-End Automated Rubric Evaluator (130 Points)
```bash
python scripts/evaluator.py --base-url http://127.0.0.1:8000
```

---

## Cloud Deployment (Always-On Container)

---

## Environment Configuration (.env.example)

Copy `.env.example` to `.env` for local runs without Docker Compose. No live secrets or API keys are committed to the repository or its Git history.

| Variable | Default (`.env.example`) | Purpose |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql://tomato:tomato_password@localhost:5432/tomato_dispatch` | PostgreSQL 16 connection URI |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis 7 connection URI (GEO, queue, Pub/Sub, Lua rate limits) |
| `DB_POOL_MIN` / `DB_POOL_MAX` | `4` / `32` *(Railway prod: `2` / `40`)* | Semaphore-guarded PostgreSQL connection pool bounds |
| `REDIS_MAX_CONNECTIONS` | `128` | Redis connection pool limit |
| `JWT_SECRET` / `JWT_TTL_SECONDS` | Placeholder / `86400` | HS256 JWT signing secret and token expiry |
| `ENABLE_EVAL_HOOKS` | `true` | Enables `POST /api/eval/actors` for automated evaluation |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 signing secret for `POST /api/payments/webhook` |
| `WEBHOOK_TOLERANCE_SECONDS` | `300` | Replay protection window in seconds |
| `RIDER_OFFLINE_SECONDS` | `60` | Silence threshold before a rider is marked offline and pruned |
| `OFFER_TTL_SECONDS` | `30` | Dispatch offer timeout before automatic rerouting |
| `DISPATCH_WORKERS` | `4` | Async Redis queue dispatch worker threads |
| `ENABLE_BATCHING` / `ENABLE_SURGE` / `ENABLE_RATE_LIMIT` | `true` / `true` / `true` | Feature flags for bonus features |
| `RATE_LIMIT_DEFAULT_RPM` / `LOCATION` / `SUPPORT` | `2400` / `6000` / `60` | Sliding-window per-actor limits (req/min) |
| `GEMINI_API_KEY` / `GEMINI_MODEL` | *(blank)* / `gemini-2.5-flash` | Optional LLM phrasing for `/api/support/ask` (deterministic grounded fallback when blank) |

---

## Test Logins

No hardcoded credentials are stored in the repository. Generate fresh JWTs for all roles in one request, or register/login manually:

### Option 1: Instant Tokens for All Roles (`POST /api/eval/actors`)
```bash
curl -X POST [https://web-production-9740c960.up.railway.app/api/eval/actors](https://web-production-9740c960.up.railway.app/api/eval/actors) \
  -H "Content-Type: application/json" \
  -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":28.5355,"lng":77.3910},"rider_capacity":2}'
```

### Option 2: Register & Login Manually (`customer`, `restaurant`, `rider`, `admin`)
```bash
curl -X POST [https://web-production-9740c960.up.railway.app/api/auth/register](https://web-production-9740c960.up.railway.app/api/auth/register) \
  -H "Content-Type: application/json" \
  -d '{"email":"demo.customer@tomato.local","password":"password123","role":"customer","name":"Demo Customer","lat":28.5450,"lng":77.4000}'

curl -X POST [https://web-production-9740c960.up.railway.app/api/auth/login](https://web-production-9740c960.up.railway.app/api/auth/login) \
  -H "Content-Type: application/json" \
  -d '{"email":"demo.customer@tomato.local","password":"password123"}'
```
Paste the returned token into **Authorize** in Swagger UI at `https://web-production-9740c960.up.railway.app/docs`.

---

## Feature Status

Verified against the live Railway deployment (`https://web-production-9740c960.up.railway.app`) via `tests/test_suite.py` and `scripts/evaluator.py` (**125/130** over cross-continent HTTPS; **300/300** orders delivered in **94.92s** with **0** errors).

| Feature | Status | Details |
| :--- | :--- | :--- |
| **M1: Auth, RBAC, Validation, Errors, `/docs`** | Done | HS256 JWTs for 4 roles, Pydantic validation, consistent JSON error envelope, Swagger UI at `/docs` |
| **M2: Order State Machine & Idempotency** | Done | Strict `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` + cancel guards; `pg_advisory_xact_lock` + `UNIQUE` |
| **M3: Rider Locations & 60s Offline Detection** | Done | Zero-SQL pipelined Redis GEO + heartbeat ZSET; stale pings prune GEO, revoke pending offers, and exclude riders (`10/10` on loopback) |
| **M4: Async Dispatch, 30s Timeouts & Concurrency** | Done | Redis queue + canonical `FOR UPDATE` + partial `UNIQUE` + `CHECK`; `300/300` delivered in `94.92s`, `0` double assignments, `0` capacity violations, `409 OFFER_EXPIRED` on late accept |
| **M5: Live Tracking (SSE) & Dynamic ETA** | Done | Redis Pub/Sub `GET /api/orders/:id/track` with immediate `snapshot`, live location/status events, dynamic Haversine ETA, and keepalive |
| **M6: Signed Idempotent Payment Webhooks** | Done | Raw-body HMAC-SHA256 (`whsec_aiopen_r2_test`), `<= 300s` replay protection, forged/stale rejection, duplicate deduplication |
| **M7: Tool-Grounded AI Support (`/api/support/ask`)** | Done | Always runs 4 read-only DB/Redis tools (`get_order_details`, `get_order_events`, `get_dispatch_status`, `get_live_tracking`) + deterministic `classify_delay()`; optional Gemini phrasing when `GEMINI_API_KEY` is set |
| **G1 / G2: Race Tests & Load Simulator** | Done | Concurrency race suite (`tests/test_suite.py`) + 100-rider / 300-order simulator (`scripts/simulate.py`) |
| **Bonus: Batching, Surge & Rate Limiting** | Done | 2-order route batching (`254` batched orders in live run), spatial surge radius/multiplier, atomic Redis Lua sliding-window `429` + `Retry-After` |

---

## AI Usage Log

- **Where AI helped:** Scaffolding WSGI endpoints (`app/main.py`), Pydantic validation (`app/models.py`), OpenAPI 3.1 docs (`app/openapi.py`), integration/load test harnesses, and analyzing PostgreSQL/Railway diagnostic logs under load.
- **What broke in live testing and how I fixed it:**
  1. **Cold-start PostgreSQL pool exhaustion (`too many clients already`):** Unsynchronized lazy WSGI init spawned duplicate connection pools under parallel first requests. Fixed with double-checked `threading.Lock()` around `_default_app` and `DB_POOL_MIN=2` / `DB_POOL_MAX=40`.
  2. **Offline rider race (`test_m3`):** Stale GPS pings did not immediately revoke pending offers or return `is_online: false`. Fixed with `expire_pending_offers_for_riders()`, immediate Redis GEO pruning on stale pings, and accurate `is_online` calculation.
  3. **Dispatch throughput under 300-order load:** N+1 Redis `ZSCORE` calls, N+1 busy-rider DB reads, and delayed-queue retries slowed dispatch (`291/300`). Fixed with batched `ZMSCORE`, partial index `idx_orders_ready_unassigned`, pruned/batched busy-rider queries, `1.5s` surge cache TTL, `0.2s` sweeper interval, and inline top-8 candidate fallback -> `300/300` delivered in `94.92s`.
  4. **Intermittent Railway proxy `502` (`299/300`):** Gunicorn's default 2s keepalive closed sockets ahead of Railway's edge proxy. Fixed by setting `keepalive = 75` in `gunicorn.conf.py` -> `0` errors.
- **Where deterministic code was kept intentionally:** All state transitions, idempotency locks, HMAC webhook verification, `FOR UPDATE` / `UNIQUE` / `CHECK` dispatch invariants, 30s timeouts, 60s offline pruning, support tool execution, and `classify_delay()` run deterministically in Python/SQL/Redis without LLM involvement.

Do **not** deploy on serverless platforms (like Vercel) because async Redis dispatch workers and persistent SSE streams require an always-on container.

- **Railway (Recommended):** Push repo to GitHub -> New Project -> Deploy from Repo -> add **PostgreSQL** and **Redis** services (`railway.json` + `Dockerfile` auto-detected). Set `DATABASE_URL`, `REDIS_URL`, `ENABLE_EVAL_HOOKS=true`, `WEBHOOK_SECRET=whsec_aiopen_r2_test`, and `GEMINI_API_KEY`.
- **Render:** Push repo to GitHub -> New -> Blueprint -> selects `render.yaml` automatically.
