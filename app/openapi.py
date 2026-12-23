from typing import Any, Dict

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


def build_openapi_spec(version: str = "1.0.0") -> Dict[str, Any]:
    schemas = {
        "RegisterRequest": RegisterRequest.model_json_schema(),
        "LoginRequest": LoginRequest.model_json_schema(),
        "EvalActorsRequest": EvalActorsRequest.model_json_schema(),
        "CreateOrderRequest": CreateOrderRequest.model_json_schema(),
        "UpdateOrderStatusRequest": UpdateOrderStatusRequest.model_json_schema(),
        "RiderLocationRequest": RiderLocationRequest.model_json_schema(),
        "PaymentWebhookRequest": PaymentWebhookRequest.model_json_schema(),
        "SupportAskRequest": SupportAskRequest.model_json_schema(),
        "ErrorResponse": {
            "type": "object",
            "properties": {
                "error": {
                    "type": "object",
                    "properties": {
                        "code": {"type": "string"},
                        "message": {"type": "string"},
                        "details": {},
                    },
                    "required": ["code", "message"],
                }
            },
            "required": ["error"],
        },
    }

    bearer = [{"BearerAuth": []}]

    return {
        "openapi": "3.1.0",
        "info": {
            "title": "Tomato Real-Time Food Delivery Dispatch API",
            "version": version,
            "description": (
                "High-concurrency food delivery backend with JWT RBAC, idempotent order creation, "
                "Redis GEO location tracking, async queue-driven dispatch with 30s offer timeouts, "
                "SSE live tracking + ETA, signed HMAC payment webhooks, grounded AI support, "
                "plus route batching, surge-aware dispatch, and sliding-window rate limiting."
            ),
        },
        "components": {
            "securitySchemes": {
                "BearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "bearerFormat": "JWT",
                }
            },
            "schemas": schemas,
        },
        "paths": {
            "/health": {
                "get": {
                    "tags": ["System"],
                    "summary": "Health and backend status",
                    "responses": {"200": {"description": "Healthy"}},
                }
            },
            "/api/auth/register": {
                "post": {
                    "tags": ["Auth"],
                    "summary": "Register a user (customer, restaurant, rider, admin)",
                    "requestBody": {
                        "required": True,
                        "content": {"application/json": {"schema": {"$ref": "#/components/schemas/RegisterRequest"}}},
                    },
                    "responses": {
                        "201": {"description": "Created user with JWT token"},
                        "409": {"description": "Email already exists"},
                    },
                }
            },
            "/api/auth/login": {
                "post": {
                    "tags": ["Auth"],
                    "summary": "Authenticate and obtain JWT token",
                    "requestBody": {
                        "required": True,
                        "content": {"application/json": {"schema": {"$ref": "#/components/schemas/LoginRequest"}}},
                    },
                    "responses": {
                        "200": {"description": "JWT access token"},
                        "401": {"description": "Invalid credentials"},
                    },
                }
            },
            "/api/eval/actors": {
                "post": {
                    "tags": ["Eval Hooks"],
                    "summary": "Seed evaluation riders, restaurants, and customers (requires ENABLE_EVAL_HOOKS=true)",
                    "requestBody": {
                        "required": True,
                        "content": {"application/json": {"schema": {"$ref": "#/components/schemas/EvalActorsRequest"}}},
                    },
                    "responses": {
                        "201": {"description": "Seeded actors with JWTs and capacities"},
                        "403": {"description": "Eval hooks disabled"},
                    },
                }
            },
            "/api/orders": {
                "post": {
                    "tags": ["Orders"],
                    "summary": "Create an order idempotently (Idempotency-Key header)",
                    "security": bearer,
                    "parameters": [
                        {
                            "name": "Idempotency-Key",
                            "in": "header",
                            "required": False,
                            "schema": {"type": "string"},
                            "description": "Unique key guaranteeing at-most-once order creation",
                        }
                    ],
                    "requestBody": {
                        "required": True,
                        "content": {"application/json": {"schema": {"$ref": "#/components/schemas/CreateOrderRequest"}}},
                    },
                    "responses": {
                        "201": {"description": "Order created (or idempotently replayed)"},
                        "409": {"description": "Idempotency key reused with different payload"},
                    },
                }
            },
            "/api/orders/{id}": {
                "get": {
                    "tags": ["Orders"],
                    "summary": "Get order details including status, total, live rider location, and ETA",
                    "security": bearer,
                    "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
                    "responses": {
                        "200": {"description": "Order JSON with id, status, total, and live tracking metadata"},
                        "404": {"description": "Order not found"},
                    },
                }
            },
            "/api/orders/{id}/status": {
                "post": {
                    "tags": ["Orders"],
                    "summary": "Transition order status along legal state machine",
                    "security": bearer,
                    "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
                    "requestBody": {
                        "required": True,
                        "content": {
                            "application/json": {"schema": {"$ref": "#/components/schemas/UpdateOrderStatusRequest"}}
                        },
                    },
                    "responses": {
                        "200": {"description": "Updated order"},
                        "409": {"description": "Illegal transition or unpaid order"},
                    },
                }
            },
            "/api/orders/{id}/track": {
                "get": {
                    "tags": ["Tracking"],
                    "summary": "Subscribe to real-time SSE tracking stream (location, status, live ETA)",
                    "security": bearer,
                    "parameters": [
                        {"name": "id", "in": "path", "required": True, "schema": {"type": "string"}},
                        {
                            "name": "token",
                            "in": "query",
                            "required": False,
                            "schema": {"type": "string"},
                            "description": "Optional JWT query parameter for EventSource clients",
                        },
                    ],
                    "responses": {
                        "200": {
                            "description": "Server-Sent Events stream (text/event-stream)",
                            "content": {"text/event-stream": {"schema": {"type": "string"}}},
                        }
                    },
                }
            },
            "/api/riders/{id}/location": {
                "post": {
                    "tags": ["Riders"],
                    "summary": "Ingest high-frequency rider GPS location ping (every 5s)",
                    "security": bearer,
                    "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
                    "requestBody": {
                        "required": True,
                        "content": {"application/json": {"schema": {"$ref": "#/components/schemas/RiderLocationRequest"}}},
                    },
                    "responses": {"200": {"description": "Location ingested into Redis GEO + Pub/Sub fanout"}},
                }
            },
            "/api/riders/{id}/offers": {
                "get": {
                    "tags": ["Dispatch"],
                    "summary": "List active pending dispatch offers for a rider",
                    "security": bearer,
                    "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
                    "responses": {"200": {"description": "Active pending offers"}},
                }
            },
            "/api/riders/{id}/offers/{offerId}/accept": {
                "post": {
                    "tags": ["Dispatch"],
                    "summary": "Atomically accept a pending dispatch offer (race-safe & capacity-enforced)",
                    "security": bearer,
                    "parameters": [
                        {"name": "id", "in": "path", "required": True, "schema": {"type": "string"}},
                        {"name": "offerId", "in": "path", "required": True, "schema": {"type": "string"}},
                    ],
                    "responses": {
                        "200": {"description": "Offer accepted and order assigned"},
                        "409": {"description": "Offer expired, order already assigned, or rider at capacity"},
                    },
                }
            },
            "/api/riders/{id}/offers/{offerId}/reject": {
                "post": {
                    "tags": ["Dispatch"],
                    "summary": "Reject a pending dispatch offer and immediately re-dispatch to next rider",
                    "security": bearer,
                    "parameters": [
                        {"name": "id", "in": "path", "required": True, "schema": {"type": "string"}},
                        {"name": "offerId", "in": "path", "required": True, "schema": {"type": "string"}},
                    ],
                    "responses": {"200": {"description": "Offer rejected and order re-queued"}},
                }
            },
            "/api/payments/webhook": {
                "post": {
                    "tags": ["Payments"],
                    "summary": "Signed HMAC-SHA256 payment webhook (idempotent + replay-protected)",
                    "parameters": [
                        {
                            "name": "X-Signature",
                            "in": "header",
                            "required": True,
                            "schema": {"type": "string"},
                            "description": "t=<unix seconds>,v1=<hex HMAC-SHA256(secret, '<t>.<raw body>')>",
                        }
                    ],
                    "requestBody": {
                        "required": True,
                        "content": {"application/json": {"schema": {"$ref": "#/components/schemas/PaymentWebhookRequest"}}},
                    },
                    "responses": {
                        "200": {"description": "Webhook verified and processed idempotently"},
                        "401": {"description": "Forged signature or expired replay timestamp"},
                    },
                }
            },
            "/api/support/ask": {
                "post": {
                    "tags": ["AI Support"],
                    "summary": "Tool-grounded AI support answering order status and delay questions + ops classification",
                    "security": bearer,
                    "requestBody": {
                        "required": True,
                        "content": {"application/json": {"schema": {"$ref": "#/components/schemas/SupportAskRequest"}}},
                    },
                    "responses": {"200": {"description": "Grounded answer with tool_calls trace and delay_reason"}},
                }
            },
            "/api/ops/surge": {
                "get": {
                    "tags": ["Bonus Ops"],
                    "summary": "Inspect live surge zones and demand/supply multipliers",
                    "responses": {"200": {"description": "Surge zones summary"}},
                }
            },
            "/api/ops/metrics": {
                "get": {
                    "tags": ["Bonus Ops"],
                    "summary": "Inspect live invariant counters (double assignments, capacity violations, batching, queue depth)",
                    "responses": {"200": {"description": "Operational metrics"}},
                }
            },
        },
    }


SWAGGER_UI_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Tomato Dispatch API — OpenAPI Docs</title>
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css" />
  <style>
    body { margin: 0; background: #fafafa; }
    .topbar { display: none; }
  </style>
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    window.onload = function () {
      window.ui = SwaggerUIBundle({
        url: "/openapi.json",
        dom_id: "#swagger-ui",
        deepLinking: true,
        presets: [SwaggerUIBundle.presets.apis],
      });
    };
  </script>
</body>
</html>
"""
