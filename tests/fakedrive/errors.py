"""Google-shaped API errors for the fake Drive server.

Error bodies follow the JSON shape shown in the Drive "Resolve errors" guide:

    {"error": {"code": 404, "message": "...", "errors": [{"domain": "global",
     "reason": "notFound", "message": "...", "location": "fileId",
     "locationType": "parameter"}], "status": "NOT_FOUND"}}

The top-level "status" string is what current Google front ends add; it is
listed in docs/developer/fake-drive-assumptions.md as unconfirmed for every reason.
"""

from __future__ import annotations

from typing import Dict, Optional

STATUS_NAMES = {
    400: "INVALID_ARGUMENT",
    401: "UNAUTHENTICATED",
    403: "PERMISSION_DENIED",
    404: "NOT_FOUND",
    409: "ALREADY_EXISTS",
    410: "FAILED_PRECONDITION",
    412: "FAILED_PRECONDITION",
    416: "OUT_OF_RANGE",
    429: "RESOURCE_EXHAUSTED",
    500: "INTERNAL",
    502: "UNAVAILABLE",
    503: "UNAVAILABLE",
    504: "DEADLINE_EXCEEDED",
}


class ApiError(Exception):
    """An error rendered as a Google API JSON error response."""

    def __init__(
        self,
        code: int,
        reason: str,
        message: str,
        *,
        domain: str = "global",
        location: Optional[str] = None,
        location_type: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        status: Optional[str] = None,
    ) -> None:
        super().__init__(f"{code} {reason}: {message}")
        self.code = code
        self.reason = reason
        self.message = message
        self.domain = domain
        self.location = location
        self.location_type = location_type
        self.headers = dict(headers or {})
        self.status = status or STATUS_NAMES.get(code, "UNKNOWN")

    def body(self) -> dict:
        item = {"message": self.message, "domain": self.domain, "reason": self.reason}
        if self.location is not None:
            item["location"] = self.location
            item["locationType"] = self.location_type or "parameter"
        return {
            "error": {
                "code": self.code,
                "message": self.message,
                "errors": [item],
                "status": self.status,
            }
        }


class NotImplementedByFake(Exception):
    """A real Drive endpoint the fake does not model.

    Rendered as HTTP 501 with an X-Fakedrive-Not-Implemented header and a body
    that is deliberately NOT Google-shaped, so nobody mistakes it for real
    Drive behaviour.
    """


class OAuthError(Exception):
    """An OAuth2 token-endpoint style error: {"error": ..., "error_description": ...}."""

    def __init__(self, code: int, error: str, description: str) -> None:
        super().__init__(f"{code} {error}: {description}")
        self.code = code
        self.error = error
        self.description = description

    def body(self) -> dict:
        return {"error": self.error, "error_description": self.description}


# ---------------------------------------------------------------------------
# Constructors for the errors the fake raises in more than one place.
# ---------------------------------------------------------------------------


def file_not_found(file_id: str, location: str = "fileId") -> ApiError:
    return ApiError(
        404,
        "notFound",
        f"File not found: {file_id}.",
        location=location,
        location_type="parameter",
    )


def drive_not_found(drive_id: str) -> ApiError:
    return ApiError(
        404,
        "notFound",
        f"Shared drive not found: {drive_id}",
        location="driveId",
        location_type="parameter",
    )


def invalid_value(param: str, value: str = "", message: Optional[str] = None) -> ApiError:
    return ApiError(
        400,
        "invalid",
        message or "Invalid Value",
        location=param,
        location_type="parameter",
    )


def bad_request(message: str, location: Optional[str] = None) -> ApiError:
    return ApiError(
        400,
        "badRequest",
        message,
        location=location,
        location_type="parameter" if location else None,
    )


def required_param(param: str) -> ApiError:
    return ApiError(
        400,
        "required",
        f"Required parameter: {param}",
        location=param,
        location_type="parameter",
    )


def insufficient_permissions(file_id: str) -> ApiError:
    return ApiError(
        403,
        "insufficientFilePermissions",
        f"The user does not have sufficient permissions for file {file_id}.",
    )


def field_not_writable() -> ApiError:
    return ApiError(
        403,
        "fieldNotWritable",
        "The resource body includes fields which are not directly writable.",
    )


def parents_not_writable() -> ApiError:
    return ApiError(
        403,
        "fieldNotWritable",
        "The parents field is not directly writable in update requests. "
        "Use the addParents and removeParents parameters instead.",
    )


def login_required() -> ApiError:
    return ApiError(
        401,
        "required",
        "Login Required.",
        location="Authorization",
        location_type="header",
        headers={"WWW-Authenticate": 'Bearer realm="https://accounts.google.com/"'},
    )


def invalid_credentials() -> ApiError:
    return ApiError(
        401,
        "authError",
        "Invalid Credentials",
        location="Authorization",
        location_type="header",
        headers={
            "WWW-Authenticate": 'Bearer realm="https://accounts.google.com/", error="invalid_token"'
        },
    )


def insufficient_scopes() -> ApiError:
    return ApiError(
        403,
        "insufficientPermissions",
        "Request had insufficient authentication scopes.",
        headers={
            "WWW-Authenticate": 'Bearer realm="https://accounts.google.com/", error="insufficient_scope"'
        },
    )


def insufficient_space_scopes() -> ApiError:
    # Reason and message from memory, not from public docs; see
    # docs/developer/fake-drive-assumptions.md ("appDataFolder space without the appdata scope").
    return ApiError(
        403,
        "insufficientScopes",
        "The granted scopes do not give access to all of the requested spaces.",
        location="spaces",
    )


# Presets used by fault injection and by the quota check.

def preset(kind: str, retry_after: Optional[float] = None) -> ApiError:
    """Build a canned error by name. Used by the fault-injection API."""
    headers = {}
    if retry_after is not None:
        headers["Retry-After"] = str(int(retry_after)) if float(retry_after).is_integer() else str(retry_after)
    table = {
        "rateLimit429": (429, "rateLimitExceeded", "Rate Limit Exceeded", "usageLimits"),
        "rateLimitExceeded": (403, "rateLimitExceeded", "Rate Limit Exceeded", "usageLimits"),
        "userRateLimitExceeded": (403, "userRateLimitExceeded", "User Rate Limit Exceeded", "usageLimits"),
        "dailyLimitExceeded": (403, "dailyLimitExceeded", "Daily Limit Exceeded", "usageLimits"),
        "storageQuotaExceeded": (403, "storageQuotaExceeded", "The user's Drive storage quota has been exceeded.", "global"),
        "backendError": (500, "backendError", "Backend Error", "global"),
        "internalError": (500, "internalError", "Internal Error", "global"),
        "badGateway": (502, "backendError", "Bad Gateway", "global"),
        "serviceUnavailable": (503, "backendError", "Service Unavailable", "global"),
        "gatewayTimeout": (504, "backendError", "Gateway Timeout", "global"),
        "authError": (401, "authError", "Invalid Credentials", "global"),
        "notFound": (404, "notFound", "File not found: .", "global"),
        "invalidPageToken400": (400, "invalid", "Invalid Value", "global"),
        "invalidPageToken410": (410, "invalid", "Invalid Value", "global"),
        "insufficientFilePermissions": (403, "insufficientFilePermissions", "The user does not have sufficient permissions for this file.", "global"),
    }
    if kind not in table:
        raise KeyError(f"unknown error preset {kind!r}; known: {sorted(table)}")
    code, reason, message, domain = table[kind]
    location = location_type = None
    if kind == "authError":
        location, location_type = "Authorization", "header"
        headers.setdefault("WWW-Authenticate", 'Bearer realm="https://accounts.google.com/", error="invalid_token"')
    if kind.startswith("invalidPageToken"):
        location, location_type = "pageToken", "parameter"
    return ApiError(code, reason, message, domain=domain, location=location,
                    location_type=location_type, headers=headers)
