import hashlib
import hmac
import time
from typing import Any, Dict, Optional, Tuple

from app.cache.redis_backend import RedisBackend
from app.config import Settings
from app.db.store import DataStore
from app.errors import unauthorized
from app.models import PaymentWebhookRequest


class PaymentWebhookService:
    """
    Verifies Stripe-style HMAC-SHA256 webhook signatures over exact raw request bytes:
      Header: X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
    Rejects forged signatures and stale replay timestamps (> webhook_tolerance_seconds),
    and deduplicates events idempotently by event.id.
    """

    def __init__(self, settings: Settings, store: DataStore, cache: RedisBackend):
        self.settings = settings
        self.store = store
        self.cache = cache

    @staticmethod
    def parse_signature_header(header_value: Optional[str]) -> Tuple[int, str]:
        if not header_value:
            raise unauthorized("Missing X-Signature header", code="MISSING_WEBHOOK_SIGNATURE")
        parts: Dict[str, str] = {}
        for chunk in header_value.split(","):
            chunk = chunk.strip()
            if "=" not in chunk:
                continue
            k, v = chunk.split("=", 1)
            parts[k.strip()] = v.strip()
        if "t" not in parts or "v1" not in parts:
            raise unauthorized("Malformed X-Signature header; expected 't=<unix>,v1=<hex>'", code="INVALID_WEBHOOK_SIGNATURE")
        try:
            ts = int(parts["t"])
        except ValueError:
            raise unauthorized("Invalid timestamp in X-Signature header", code="INVALID_WEBHOOK_TIMESTAMP")
        return ts, parts["v1"]

    def verify_signature(self, raw_body: bytes, signature_header: Optional[str], now: Optional[float] = None) -> int:
        ts, provided_v1 = self.parse_signature_header(signature_header)
        current = int(now if now is not None else time.time())
        if abs(current - ts) > self.settings.webhook_tolerance_seconds:
            raise unauthorized(
                f"Webhook timestamp outside allowed tolerance ({self.settings.webhook_tolerance_seconds}s)",
                code="WEBHOOK_TIMESTAMP_EXPIRED",
            )
        signed_payload = f"{ts}.".encode("utf-8") + raw_body
        expected_v1 = hmac.new(
            self.settings.webhook_secret.encode("utf-8"),
            signed_payload,
            hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(expected_v1, provided_v1.lower()):
            raise unauthorized("Invalid webhook HMAC signature", code="INVALID_WEBHOOK_SIGNATURE")
        return ts

    def handle_webhook(self, raw_body: bytes, signature_header: Optional[str], payload: PaymentWebhookRequest) -> Dict[str, Any]:
        self.verify_signature(raw_body=raw_body, signature_header=signature_header)
        result = self.store.process_payment_webhook(
            event_id=payload.id,
            event_type=payload.type,
            order_id=payload.data.order_id,
            amount=payload.data.amount,
        )
        if result.get("processed"):
            self.cache.publish(
                f"tracking:order:{payload.data.order_id}",
                {
                    "event": "status_update",
                    "order_id": payload.data.order_id,
                    "status": result.get("order_status"),
                    "payment_status": result.get("payment_status"),
                    "updated_at": time.time(),
                },
            )
        return result
