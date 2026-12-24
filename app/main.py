import atexit
import json
import time
from typing import Any, Dict, Optional, Tuple, Type

from pydantic import BaseModel, ValidationError
from werkzeug.exceptions import HTTPException, MethodNotAllowed, NotFound
from werkzeug.routing import Map, Rule
from werkzeug.wrappers import Request, Response

from app.auth.jwt_auth import (
    create_access_token,
    decode_access_token,
    extract_bearer_token,
    hash_password,
    require_roles,
    verify_password,
)
from app.cache.redis_backend import RedisBackend
from app.config import Settings
from app.db.store import DataStore
from app.dispatch.batching import RouteBatcher
from app.dispatch.surge import SurgeEngine
from app.dispatch.worker import DispatchService
from app.errors import APIError, bad_request, forbidden, unauthorized
from app.eval_hooks.service import EvalHookService
from app.locations.service import LocationService
from app.middleware.rate_limit import RateLimiter
from app.models import (
    CreateOrderRequest,
    EvalActorsRequest,
    LoginRequest,
    PaymentWebhookRequest,
    RegisterRequest,
    RiderLocationRequest,
    SupportAskRequest,
    UpdateOrderStatusRequest,
)
from app.openapi import SWAGGER_UI_HTML, build_openapi_spec
from app.orders.service import OrderService
from app.payments.service import PaymentWebhookService
from app.support.agent import SupportAgentService
from app.support.tools import SupportToolset
from app.tracking.sse import TrackingSSEService


class TomatoApplication:
    """
    Production WSGI application wiring all modular services together cleanly.
    Runs cleanly under Gunicorn (gthread), Werkzeug threaded server, or TestClient.
    """

    def __init__(self, settings: Optional[Settings] = None, start_workers: bool = True):
        self.settings = settings or Settings.from_env()
        self.started_at = time.time()

        # Core infrastructure
        self.store = DataStore(
            self.settings.database_url,
            min_conn=self.settings.db_pool_min,
            max_conn=self.settings.db_pool_max,
        )
        self.cache = RedisBackend(
            self.settings.redis_url,
            max_connections=self.settings.redis_max_connections,
        )

        # Domain services
        self.location_service = LocationService(self.settings, self.store, self.cache)
        self.surge_engine = SurgeEngine(self.settings, self.store, self.cache)
        self.batcher = RouteBatcher(self.settings)
        self.dispatch_service = DispatchService(
            settings=self.settings,
            store=self.store,
            cache=self.cache,
            location_service=self.location_service,
            surge_engine=self.surge_engine,
            batcher=self.batcher,
        )
        self.order_service = OrderService(
            store=self.store,
            cache=self.cache,
            location_service=self.location_service,
            dispatch_service=self.dispatch_service,
            surge_engine=self.surge_engine,
        )
        self.payment_service = PaymentWebhookService(self.settings, self.store, self.cache)
        self.tracking_service = TrackingSSEService(self.settings, self.cache, self.order_service)
        self.support_toolset = SupportToolset(self.settings, self.store, self.cache, self.location_service)
        self.support_agent = SupportAgentService(self.settings, self.store, self.support_toolset)
        self.eval_service = EvalHookService(self.settings, self.store, self.cache)
        self.rate_limiter = RateLimiter(self.settings, self.cache)
        self._openapi_spec = build_openapi_spec(self.settings.version)

        # URL routing map
        self.url_map = Map(
            [
                Rule("/", endpoint="root", methods=["GET"]),
                Rule("/health", endpoint="health", methods=["GET"]),
                Rule("/docs", endpoint="docs", methods=["GET"]),
                Rule("/openapi.json", endpoint="openapi_json", methods=["GET"]),
                Rule("/api/auth/register", endpoint="auth_register", methods=["POST"]),
                Rule("/api/auth/login", endpoint="auth_login", methods=["POST"]),
                Rule("/api/auth/me", endpoint="auth_me", methods=["GET"]),
                Rule("/api/eval/actors", endpoint="eval_actors", methods=["POST"]),
                Rule("/api/orders", endpoint="create_order", methods=["POST"]),
                Rule("/api/orders/<order_id>", endpoint="get_order", methods=["GET"]),
                Rule("/api/orders/<order_id>/status", endpoint="update_order_status", methods=["POST"]),
                Rule("/api/orders/<order_id>/track", endpoint="track_order", methods=["GET"]),
                Rule("/api/riders/<rider_id>/location", endpoint="rider_location", methods=["POST"]),
                Rule("/api/riders/<rider_id>/offers", endpoint="rider_offers", methods=["GET"]),
                Rule("/api/riders/<rider_id>/offers/<offer_id>/accept", endpoint="accept_offer", methods=["POST"]),
                Rule("/api/riders/<rider_id>/offers/<offer_id>/reject", endpoint="reject_offer", methods=["POST"]),
                Rule("/api/payments/webhook", endpoint="payment_webhook", methods=["POST"]),
                Rule("/api/support/ask", endpoint="support_ask", methods=["POST"]),
                Rule("/api/ops/surge", endpoint="ops_surge", methods=["GET"]),
                Rule("/api/ops/metrics", endpoint="ops_metrics", methods=["GET"]),
            ]
        )

        if start_workers:
            self.dispatch_service.start()

    def shutdown(self) -> None:
        self.dispatch_service.stop()
        self.cache.close()
        self.store.close()

    # ---------- Helpers ----------
    @staticmethod
    def _json_response(
        data: Any,
        status: int = 200,
        headers: Optional[Dict[str, str]] = None,
    ) -> Response:
        resp = Response(
            json.dumps(data, separators=(",", ":")),
            status=status,
            mimetype="application/json",
        )
        resp.headers["Access-Control-Allow-Origin"] = "*"
        resp.headers["Access-Control-Allow-Headers"] = "Authorization, Content-Type, Idempotency-Key, X-Signature"
        resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
        if headers:
            for k, v in headers.items():
                resp.headers[k] = v
        return resp

    @staticmethod
    def _parse_json_body(request: Request, model_cls: Type[BaseModel]) -> Tuple[BaseModel, bytes]:
        raw = request.get_data(cache=True)
        if not raw:
            raise bad_request("Request body must be valid JSON", code="EMPTY_BODY")
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise bad_request(f"Malformed JSON body: {exc}", code="INVALID_JSON")
        if not isinstance(parsed, dict):
            raise bad_request("JSON body must be an object", code="INVALID_JSON")
        try:
            model = model_cls.model_validate(parsed)
        except ValidationError as exc:
            errors = [
                {"field": ".".join(str(x) for x in e.get("loc", ())), "message": e.get("msg", "invalid")}
                for e in exc.errors()
            ]
            raise bad_request("Input validation failed", code="VALIDATION_ERROR", details=errors)
        return model, raw

    def _authenticate(self, request: Request, allow_query_token: bool = False) -> Dict[str, Any]:
        qtoken = request.args.get("token") if allow_query_token else None
        token = extract_bearer_token(request.headers.get("Authorization"), query_token=qtoken)
        return decode_access_token(token, self.settings.jwt_secret)

    # ---------- Endpoint Handlers ----------
    def handle_root(self, request: Request) -> Response:
        return self._json_response(
            {
                "service": self.settings.app_name,
                "version": self.settings.version,
                "docs": "/docs",
                "openapi": "/openapi.json",
                "health": "/health",
                "features": {
                    "async_dispatch": True,
                    "sse_tracking": True,
                    "ai_support": True,
                    "route_batching": self.settings.enable_batching,
                    "surge_aware_dispatch": self.settings.enable_surge,
                    "sliding_window_rate_limit": self.settings.enable_rate_limit,
                },
            }
        )

    def handle_health(self, request: Request) -> Response:
        return self._json_response(
            {
                "status": "ok",
                "uptime_seconds": round(time.time() - self.started_at, 2),
                "database": "postgresql",
                "database_ok": self.store.ping(),
                "cache": "redis",
                "redis_ok": self.cache.ping(),
                "dispatch_queue_depth": self.cache.dispatch_queue_depth(),
                "eval_hooks_enabled": self.settings.enable_eval_hooks,
                "offer_ttl_seconds": self.settings.offer_ttl_seconds,
                "rider_offline_seconds": self.settings.rider_offline_seconds,
            }
        )

    def handle_docs(self, request: Request) -> Response:
        return Response(SWAGGER_UI_HTML, status=200, mimetype="text/html")

    def handle_openapi_json(self, request: Request) -> Response:
        return self._json_response(self._openapi_spec)

    def handle_auth_register(self, request: Request) -> Response:
        req, _ = self._parse_json_body(request, RegisterRequest)
        user = self.store.create_user(
            email=req.email.lower().strip(),
            password_hash=hash_password(req.password),
            role=req.role,
            name=req.name,
            lat=req.lat,
            lng=req.lng,
            capacity=req.capacity,
        )
        if req.role == "rider" and req.lat is not None and req.lng is not None:
            self.cache.update_rider_location(user["id"], req.lat, req.lng, time.time())
        token = create_access_token(user["id"], user["role"], self.settings.jwt_secret, self.settings.jwt_ttl_seconds)
        return self._json_response({"user": user, "token": token}, status=201)

    def handle_auth_login(self, request: Request) -> Response:
        req, _ = self._parse_json_body(request, LoginRequest)
        user = self.store.get_user_by_email(req.email.lower().strip())
        if not user or not verify_password(req.password, user["password_hash"]):
            raise unauthorized("Invalid email or password", code="INVALID_CREDENTIALS")
        token = create_access_token(user["id"], user["role"], self.settings.jwt_secret, self.settings.jwt_ttl_seconds)
        return self._json_response(
            {
                "user": {"id": user["id"], "email": user["email"], "role": user["role"], "name": user["name"]},
                "token": token,
            }
        )

    def handle_auth_me(self, request: Request) -> Response:
        claims = self._authenticate(request)
        return self._json_response({"id": claims["sub"], "role": claims["role"]})

    def handle_eval_actors(self, request: Request) -> Response:
        req, _ = self._parse_json_body(request, EvalActorsRequest)
        result = self.eval_service.create_actors(req)
        return self._json_response(result, status=201)

    def handle_create_order(self, request: Request) -> Response:
        claims = require_roles(self._authenticate(request), ("customer", "admin"))
        req, _ = self._parse_json_body(request, CreateOrderRequest)
        idem_key = request.headers.get("Idempotency-Key")
        order, replayed = self.order_service.create_order(
            req=req,
            customer_id=claims["sub"],
            idempotency_key=idem_key,
        )
        headers = {"X-Idempotent-Replay": "true"} if replayed else {}
        return self._json_response(order, status=201, headers=headers)

    def handle_get_order(self, request: Request, order_id: str) -> Response:
        claims = self._authenticate(request)
        order = self.order_service.get_order_for_actor(order_id, claims["sub"], claims["role"])
        return self._json_response(order)

    def handle_update_order_status(self, request: Request, order_id: str) -> Response:
        claims = self._authenticate(request)
        req, _ = self._parse_json_body(request, UpdateOrderStatusRequest)
        order = self.order_service.update_status(
            order_id=order_id,
            target_status=req.status,
            actor_id=claims["sub"],
            actor_role=claims["role"],
            reason=req.reason,
        )
        return self._json_response(order)

    def handle_track_order(self, request: Request, order_id: str) -> Response:
        claims = self._authenticate(request, allow_query_token=True)
        max_events = request.args.get("max_events", type=int)
        timeout_s = request.args.get("timeout", type=float)
        stream = self.tracking_service.stream_order(
            order_id=order_id,
            actor_id=claims["sub"],
            actor_role=claims["role"],
            max_events=max_events,
            timeout_seconds=timeout_s,
        )
        return Response(
            stream,
            status=200,
            mimetype="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
                "Access-Control-Allow-Origin": "*",
            },
            direct_passthrough=True,
        )

    def handle_rider_location(self, request: Request, rider_id: str) -> Response:
        claims = require_roles(self._authenticate(request), ("rider", "admin"))
        req, _ = self._parse_json_body(request, RiderLocationRequest)
        result = self.location_service.ingest_ping(
            rider_id=rider_id,
            lat=req.lat,
            lng=req.lng,
            actor_id=claims["sub"],
            actor_role=claims["role"],
            speed_kmh=req.speed_kmh,
            heading=req.heading,
            timestamp=req.timestamp,
        )
        return self._json_response(result)

    def handle_rider_offers(self, request: Request, rider_id: str) -> Response:
        claims = require_roles(self._authenticate(request), ("rider", "admin"))
        if claims["role"] == "rider" and claims["sub"] != rider_id:
            raise forbidden("Riders can only view their own offers", code="FORBIDDEN_RIDER_ACCESS")
        offers = self.store.get_rider_active_offers(rider_id)
        return self._json_response({"offers": offers})

    def handle_accept_offer(self, request: Request, rider_id: str, offer_id: str) -> Response:
        claims = require_roles(self._authenticate(request), ("rider", "admin"))
        result = self.dispatch_service.accept_offer(
            rider_id=rider_id,
            offer_id=offer_id,
            actor_id=claims["sub"],
            actor_role=claims["role"],
        )
        return self._json_response(result)

    def handle_reject_offer(self, request: Request, rider_id: str, offer_id: str) -> Response:
        claims = require_roles(self._authenticate(request), ("rider", "admin"))
        result = self.dispatch_service.reject_offer(
            rider_id=rider_id,
            offer_id=offer_id,
            actor_id=claims["sub"],
            actor_role=claims["role"],
        )
        return self._json_response(result)

    def handle_payment_webhook(self, request: Request) -> Response:
        req, raw = self._parse_json_body(request, PaymentWebhookRequest)
        sig = request.headers.get("X-Signature")
        result = self.payment_service.handle_webhook(raw_body=raw, signature_header=sig, payload=req)
        return self._json_response(result)

    def handle_support_ask(self, request: Request) -> Response:
        claims = self._authenticate(request)
        req, _ = self._parse_json_body(request, SupportAskRequest)
        result = self.support_agent.ask(
            order_id=req.order_id,
            question=req.question,
            actor_id=claims["sub"],
            actor_role=claims["role"],
        )
        return self._json_response(result)

    def handle_ops_surge(self, request: Request) -> Response:
        lat = request.args.get("lat", type=float)
        lng = request.args.get("lng", type=float)
        if lat is not None and lng is not None:
            return self._json_response(self.surge_engine.evaluate_zone(lat, lng, bypass_cache=True))
        return self._json_response({"zones": self.surge_engine.get_all_active_zones()})

    def handle_ops_metrics(self, request: Request) -> Response:
        metrics = self.store.get_system_metrics()
        metrics.update(
            {
                "cache_backend": self.cache.backend_name,
                "dispatch_queue_depth": self.cache.dispatch_queue_depth(),
                "dispatch_attempts": self.dispatch_service.dispatch_attempts,
                "location_pings_ingested": self.location_service.total_pings_ingested,
                "online_riders_in_geo": self.cache.get_online_rider_count(
                    time.time() - self.settings.rider_offline_seconds
                ),
            }
        )
        return self._json_response(metrics)

    # ---------- WSGI Entrypoint ----------
    def dispatch_request(self, request: Request) -> Response:
        if request.method == "OPTIONS":
            return self._json_response({}, status=204)

        rl_headers: Dict[str, str] = {}
        try:
            # Determine rate limit identity (prefer JWT subject or custom client header, fallback to IP)
            client_key = request.headers.get("X-Forwarded-For", request.remote_addr or "local").split(",")[0].strip()
            auth_h = request.headers.get("Authorization")
            if auth_h and auth_h.lower().startswith("bearer "):
                # Key per actor token suffix so 100 simulated riders from 1 localhost IP get independent buckets!
                client_key = f"tok:{auth_h[-24:]}"
            rl_headers = self.rate_limiter.check(client_key=client_key, path=request.path)

            adapter = self.url_map.bind_to_environ(request.environ)
            endpoint, values = adapter.match()
            handler = getattr(self, f"handle_{endpoint}")
            response = handler(request, **values)
            for k, v in rl_headers.items():
                response.headers[k] = v
            return response

        except APIError as exc:
            merged_headers = dict(rl_headers)
            merged_headers.update(exc.headers)
            return self._json_response(exc.to_dict(), status=exc.status_code, headers=merged_headers)
        except MethodNotAllowed:
            err = APIError(405, "METHOD_NOT_ALLOWED", f"Method '{request.method}' is not allowed on '{request.path}'")
            return self._json_response(err.to_dict(), status=405, headers=rl_headers)
        except NotFound:
            err = APIError(404, "ROUTE_NOT_FOUND", f"Endpoint '{request.path}' does not exist")
            return self._json_response(err.to_dict(), status=404, headers=rl_headers)
        except HTTPException as exc:
            err = APIError(exc.code or 500, "HTTP_ERROR", exc.description or "HTTP error")
            return self._json_response(err.to_dict(), status=exc.code or 500, headers=rl_headers)
        except Exception as exc:
            err = APIError(500, "INTERNAL_SERVER_ERROR", f"Unexpected server error: {exc}")
            return self._json_response(err.to_dict(), status=500, headers=rl_headers)

    def __call__(self, environ, start_response):
        request = Request(environ)
        response = self.dispatch_request(request)
        return response(environ, start_response)


def create_app(settings: Optional[Settings] = None, start_workers: bool = True) -> TomatoApplication:
    app = TomatoApplication(settings=settings, start_workers=start_workers)
    atexit.register(app.shutdown)
    return app


import threading

# Default WSGI instance for Gunicorn: `gunicorn app.main:wsgi_app`
_default_app: Optional[TomatoApplication] = None
_default_app_lock = threading.Lock()


def wsgi_app(environ, start_response):
    global _default_app
    if _default_app is None:
        with _default_app_lock:
            if _default_app is None:
                _default_app = create_app()
    return _default_app(environ, start_response)


if __name__ == "__main__":
    from app.server import PooledWSGIServer

    cfg = Settings.from_env()
    application = create_app(cfg)
    print(f"[tomato] Listening on http://{cfg.host}:{cfg.port} (docs at /docs, cache={application.cache.backend_name})")
    server = PooledWSGIServer(cfg.host, cfg.port, application, max_workers=64)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        application.shutdown()
