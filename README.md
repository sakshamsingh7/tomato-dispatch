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

Do **not** deploy on serverless platforms (like Vercel) because async Redis dispatch workers and persistent SSE streams require an always-on container.

- **Railway (Recommended):** Push repo to GitHub -> New Project -> Deploy from Repo -> add **PostgreSQL** and **Redis** services (`railway.json` + `Dockerfile` auto-detected). Set `DATABASE_URL`, `REDIS_URL`, `ENABLE_EVAL_HOOKS=true`, `WEBHOOK_SECRET=whsec_aiopen_r2_test`, and `GEMINI_API_KEY`.
- **Render:** Push repo to GitHub -> New -> Blueprint -> selects `render.yaml` automatically.
