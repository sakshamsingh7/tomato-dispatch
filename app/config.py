import os
from dataclasses import dataclass


def _bool_env(name: str, default: bool) -> bool:
    val = os.getenv(name)
    if val is None:
        return default
    return val.strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class Settings:
    app_name: str = "Tomato Dispatch API"
    version: str = "2.0.0"
    host: str = os.getenv("HOST", "0.0.0.0")
    port: int = int(os.getenv("PORT", "8000"))

    # Storage & Cache (PostgreSQL + Redis required)
    database_url: str = os.getenv(
        "DATABASE_URL",
        "postgresql://tomato:tomato_password@localhost:5432/tomato_dispatch",
    )
    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    db_pool_min: int = int(os.getenv("DB_POOL_MIN", "4"))
    db_pool_max: int = int(os.getenv("DB_POOL_MAX", "32"))
    redis_max_connections: int = int(os.getenv("REDIS_MAX_CONNECTIONS", "128"))

    # Auth & Security
    jwt_secret: str = os.getenv("JWT_SECRET", "tomato_jwt_super_secret_key_change_in_prod_2026")
    jwt_ttl_seconds: int = int(os.getenv("JWT_TTL_SECONDS", "86400"))

    # Payments Webhook
    webhook_secret: str = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    webhook_tolerance_seconds: int = int(os.getenv("WEBHOOK_TOLERANCE_SECONDS", "300"))

    # Eval Hooks
    enable_eval_hooks: bool = _bool_env("ENABLE_EVAL_HOOKS", True)

    # Dispatch & Locations
    rider_offline_seconds: float = float(os.getenv("RIDER_OFFLINE_SECONDS", "60"))
    offer_ttl_seconds: float = float(os.getenv("OFFER_TTL_SECONDS", "30"))
    dispatch_workers: int = int(os.getenv("DISPATCH_WORKERS", "4"))
    dispatch_brpop_timeout_seconds: int = int(os.getenv("DISPATCH_BRPOP_TIMEOUT_SECONDS", "5"))
    dispatch_initial_radius_km: float = float(os.getenv("DISPATCH_INITIAL_RADIUS_KM", "5.0"))
    dispatch_max_radius_km: float = float(os.getenv("DISPATCH_MAX_RADIUS_KM", "50.0"))
    offer_sweep_interval_seconds: float = float(os.getenv("OFFER_SWEEP_INTERVAL_SECONDS", "0.5"))
    offline_sweep_interval_seconds: float = float(os.getenv("OFFLINE_SWEEP_INTERVAL_SECONDS", "5.0"))

    # Bonus: Batching
    enable_batching: bool = _bool_env("ENABLE_BATCHING", True)
    batch_max_pickup_distance_km: float = float(os.getenv("BATCH_MAX_PICKUP_DISTANCE_KM", "3.0"))
    batch_max_detour_km: float = float(os.getenv("BATCH_MAX_DETOUR_KM", "5.0"))

    # Bonus: Surge
    enable_surge: bool = _bool_env("ENABLE_SURGE", True)
    surge_grid_precision: int = int(os.getenv("SURGE_GRID_PRECISION", "2"))

    # Bonus: Rate Limiting
    enable_rate_limit: bool = _bool_env("ENABLE_RATE_LIMIT", True)
    rate_limit_default_rpm: int = int(os.getenv("RATE_LIMIT_DEFAULT_RPM", "2400"))
    rate_limit_location_rpm: int = int(os.getenv("RATE_LIMIT_LOCATION_RPM", "6000"))
    rate_limit_support_rpm: int = int(os.getenv("RATE_LIMIT_SUPPORT_RPM", "60"))

    # AI Support
    gemini_api_key: str = os.getenv("GEMINI_API_KEY", "")
    gemini_model: str = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")

    # Tracking SSE
    sse_heartbeat_seconds: float = float(os.getenv("SSE_HEARTBEAT_SECONDS", "15.0"))

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            host=os.getenv("HOST", "0.0.0.0"),
            port=int(os.getenv("PORT", "8000")),
            database_url=os.getenv(
                "DATABASE_URL",
                "postgresql://tomato:tomato_password@localhost:5432/tomato_dispatch",
            ),
            redis_url=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            db_pool_min=int(os.getenv("DB_POOL_MIN", "4")),
            db_pool_max=int(os.getenv("DB_POOL_MAX", "32")),
            redis_max_connections=int(os.getenv("REDIS_MAX_CONNECTIONS", "128")),
            jwt_secret=os.getenv("JWT_SECRET", "tomato_jwt_super_secret_key_change_in_prod_2026"),
            jwt_ttl_seconds=int(os.getenv("JWT_TTL_SECONDS", "86400")),
            webhook_secret=os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test"),
            webhook_tolerance_seconds=int(os.getenv("WEBHOOK_TOLERANCE_SECONDS", "300")),
            enable_eval_hooks=_bool_env("ENABLE_EVAL_HOOKS", True),
            rider_offline_seconds=float(os.getenv("RIDER_OFFLINE_SECONDS", "60")),
            offer_ttl_seconds=float(os.getenv("OFFER_TTL_SECONDS", "30")),
            dispatch_workers=int(os.getenv("DISPATCH_WORKERS", "4")),
            dispatch_brpop_timeout_seconds=int(os.getenv("DISPATCH_BRPOP_TIMEOUT_SECONDS", "5")),
            dispatch_initial_radius_km=float(os.getenv("DISPATCH_INITIAL_RADIUS_KM", "5.0")),
            dispatch_max_radius_km=float(os.getenv("DISPATCH_MAX_RADIUS_KM", "50.0")),
            offer_sweep_interval_seconds=float(os.getenv("OFFER_SWEEP_INTERVAL_SECONDS", "0.5")),
            offline_sweep_interval_seconds=float(os.getenv("OFFLINE_SWEEP_INTERVAL_SECONDS", "5.0")),
            enable_batching=_bool_env("ENABLE_BATCHING", True),
            batch_max_pickup_distance_km=float(os.getenv("BATCH_MAX_PICKUP_DISTANCE_KM", "3.0")),
            batch_max_detour_km=float(os.getenv("BATCH_MAX_DETOUR_KM", "5.0")),
            enable_surge=_bool_env("ENABLE_SURGE", True),
            surge_grid_precision=int(os.getenv("SURGE_GRID_PRECISION", "2")),
            enable_rate_limit=_bool_env("ENABLE_RATE_LIMIT", True),
            rate_limit_default_rpm=int(os.getenv("RATE_LIMIT_DEFAULT_RPM", "2400")),
            rate_limit_location_rpm=int(os.getenv("RATE_LIMIT_LOCATION_RPM", "6000")),
            rate_limit_support_rpm=int(os.getenv("RATE_LIMIT_SUPPORT_RPM", "60")),
            gemini_api_key=os.getenv("GEMINI_API_KEY", ""),
            gemini_model=os.getenv("GEMINI_MODEL", "gemini-2.5-flash"),
            sse_heartbeat_seconds=float(os.getenv("SSE_HEARTBEAT_SECONDS", "15.0")),
        )
