import base64
import hashlib
import hmac
import json
import time
from typing import Any, Dict, Optional, Sequence

from app.errors import forbidden, unauthorized

VALID_ROLES = ("customer", "restaurant", "rider", "admin")


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


def create_access_token(
    subject: str,
    role: str,
    secret: str,
    ttl_seconds: int = 86400,
    extra_claims: Optional[Dict[str, Any]] = None,
) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Unsupported role: {role}")
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload: Dict[str, Any] = {
        "sub": subject,
        "role": role,
        "iat": now,
        "exp": now + ttl_seconds,
    }
    if extra_claims:
        payload.update(extra_claims)

    header_b64 = _b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    payload_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header_b64}.{payload_b64}.{_b64url_encode(sig)}"


def decode_access_token(token: str, secret: str) -> Dict[str, Any]:
    if not token or token.count(".") != 2:
        raise unauthorized("Malformed JWT token", code="INVALID_TOKEN")
    header_b64, payload_b64, sig_b64 = token.split(".")
    try:
        header = json.loads(_b64url_decode(header_b64))
        if header.get("alg") != "HS256":
            raise unauthorized("Unsupported JWT algorithm", code="INVALID_TOKEN")
        signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
        expected_sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
        actual_sig = _b64url_decode(sig_b64)
        if not hmac.compare_digest(expected_sig, actual_sig):
            raise unauthorized("Invalid token signature", code="INVALID_TOKEN")
        payload = json.loads(_b64url_decode(payload_b64))
    except Exception as exc:
        if hasattr(exc, "status_code"):
            raise
        raise unauthorized("Could not parse JWT token", code="INVALID_TOKEN")

    now = int(time.time())
    if "exp" in payload and now > int(payload["exp"]):
        raise unauthorized("Token has expired", code="TOKEN_EXPIRED")
    if "sub" not in payload or payload.get("role") not in VALID_ROLES:
        raise unauthorized("Invalid token claims", code="INVALID_TOKEN")
    return payload


def hash_password(password: str, salt: Optional[str] = None) -> str:
    salt_bytes = (salt or base64.urlsafe_b64encode(hashlib.sha256(str(time.time_ns()).encode()).digest()[:12]).decode("ascii")).encode("utf-8")
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt_bytes, 100_000)
    return f"{salt_bytes.decode('utf-8')}${_b64url_encode(dk)}"


def verify_password(password: str, stored: str) -> bool:
    if "$" not in stored:
        return False
    salt_str, expected_b64 = stored.split("$", 1)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt_str.encode("utf-8"), 100_000)
    return hmac.compare_digest(_b64url_encode(dk), expected_b64)


def extract_bearer_token(auth_header: Optional[str], query_token: Optional[str] = None) -> str:
    if auth_header:
        parts = auth_header.strip().split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer" and parts[1].strip():
            return parts[1].strip()
        raise unauthorized("Authorization header must be 'Bearer <token>'", code="INVALID_AUTH_HEADER")
    if query_token and query_token.strip():
        return query_token.strip()
    raise unauthorized("Missing Authorization bearer token", code="MISSING_TOKEN")


def require_roles(claims: Dict[str, Any], allowed_roles: Sequence[str]) -> Dict[str, Any]:
    role = claims.get("role")
    if role not in allowed_roles:
        raise forbidden(
            f"Role '{role}' is not permitted for this action. Allowed: {', '.join(allowed_roles)}",
            code="FORBIDDEN_ROLE",
        )
    return claims
