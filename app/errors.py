from typing import Any, Dict, Optional


class APIError(Exception):
    """Base structured API error guaranteeing one consistent JSON error format."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: Optional[Any] = None,
        headers: Optional[Dict[str, str]] = None,
    ):
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details
        self.headers = headers or {}

    def to_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "error": {
                "code": self.code,
                "message": self.message,
            }
        }
        if self.details is not None:
            payload["error"]["details"] = self.details
        return payload


def bad_request(message: str, code: str = "VALIDATION_ERROR", details: Any = None) -> APIError:
    return APIError(400, code, message, details)


def unauthorized(message: str = "Authentication required", code: str = "UNAUTHORIZED", details: Any = None) -> APIError:
    return APIError(401, code, message, details)


def forbidden(message: str = "Insufficient permissions", code: str = "FORBIDDEN", details: Any = None) -> APIError:
    return APIError(403, code, message, details)


def not_found(message: str = "Resource not found", code: str = "NOT_FOUND", details: Any = None) -> APIError:
    return APIError(404, code, message, details)


def conflict(message: str, code: str = "CONFLICT", details: Any = None) -> APIError:
    return APIError(409, code, message, details)


def rate_limited(message: str, retry_after: int, details: Any = None) -> APIError:
    return APIError(
        429,
        "RATE_LIMIT_EXCEEDED",
        message,
        details=details,
        headers={"Retry-After": str(max(1, retry_after))},
    )
