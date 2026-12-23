import time
from typing import Dict, Tuple

from app.cache.redis_backend import RedisBackend
from app.config import Settings
from app.errors import rate_limited


class RateLimiter:
    """
    Bonus: Sliding-window rate limiter backed by Redis ZSET (atomic Lua script).
    Applies per-bucket limits so high-frequency 5s rider GPS pings and normal simulator
    traffic flow smoothly while abusive bursts receive 429 Too Many Requests + Retry-After.
    """

    def __init__(self, settings: Settings, cache: RedisBackend):
        self.settings = settings
        self.cache = cache

    def check(self, client_key: str, path: str) -> Dict[str, str]:
        if not self.settings.enable_rate_limit:
            return {}
        if path in ("/health", "/docs", "/openapi.json", "/api/eval/actors"):
            return {}

        if path.endswith("/location"):
            bucket = "location"
            limit = self.settings.rate_limit_location_rpm
        elif path.startswith("/api/support"):
            bucket = "support"
            limit = self.settings.rate_limit_support_rpm
        else:
            bucket = "default"
            limit = self.settings.rate_limit_default_rpm

        allowed, remaining, reset_at = self.cache.check_rate_limit(
            key=f"{bucket}:{client_key}",
            limit=limit,
            window_seconds=60,
        )
        headers = {
            "X-RateLimit-Limit": str(limit),
            "X-RateLimit-Remaining": str(remaining),
            "X-RateLimit-Reset": str(reset_at),
        }
        if not allowed:
            retry_after = max(1, reset_at - int(time.time()))
            err = rate_limited(
                f"Rate limit exceeded for '{bucket}' bucket ({limit} req/min)",
                retry_after=retry_after,
                details={"bucket": bucket, "limit": limit, "reset_at": reset_at},
            )
            err.headers.update(headers)
            raise err
        return headers
