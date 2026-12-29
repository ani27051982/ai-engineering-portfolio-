# RFC 7807 problem details: one exception type that carries the HTTP status, a stable
# machine-readable code and extra members, rendered as application/problem+json.
#
# Author: Animesh Kumar Dubey

"""Errors raised by the service layer and rendered by the API as problem+json."""

from __future__ import annotations

from typing import Any

PROBLEM_TYPE_PREFIX = "urn:payments-ledger:problem:"

TITLES = {
    "validation_error": "Request is not valid",
    "missing_idempotency_key": "Idempotency-Key header is required",
    "idempotency_key_reused": "Idempotency-Key was used with a different request",
    "request_in_progress": "A request with this Idempotency-Key is still in progress",
    "unauthenticated": "Sign-in is required",
    "forbidden": "The role does not allow this",
    "sign_in_unavailable": "Sign-in is unavailable",
    "not_found": "Resource not found",
    "already_exists": "Resource already exists",
    "illegal_transition": "Payment state does not allow this action",
    "invalid_amount": "Amount is not allowed",
    "invalid_settlement_file": "Settlement file is not valid",
    "ledger_invariant_violation": "Ledger invariant violated",
    "service_unavailable": "A backing service is unavailable",
    "internal_error": "Internal error",
}


class ProblemError(Exception):
    def __init__(self, status: int, code: str, detail: str, **extra: Any) -> None:
        super().__init__(detail)
        self.status = status
        self.code = code
        self.detail = detail
        self.extra = extra
        self.headers: dict[str, str] = {}

    def body(self, instance: str | None = None, request_id: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {
            "type": PROBLEM_TYPE_PREFIX + self.code,
            "title": TITLES.get(self.code, self.code.replace("_", " ").capitalize()),
            "status": self.status,
            "detail": self.detail,
            "code": self.code,
        }
        if instance:
            body["instance"] = instance
        if request_id:
            body["request_id"] = request_id
        body.update(self.extra)
        return body


def not_found(kind: str, ident: str) -> ProblemError:
    return ProblemError(404, "not_found", f"{kind} {ident} does not exist", resource=kind)


def validation(detail: str, errors: list[dict[str, Any]] | None = None) -> ProblemError:
    return ProblemError(400, "validation_error", detail, errors=errors or [])


def unavailable(detail: str, retry_after_s: int = 1) -> ProblemError:
    err = ProblemError(503, "service_unavailable", detail, retry_after_s=retry_after_s)
    err.headers["Retry-After"] = str(retry_after_s)
    return err


class UnbalancedTransaction(ProblemError):
    """Debits and credits of a journal entry differ for some currency (a bug, never input)."""

    def __init__(self, detail: str) -> None:
        super().__init__(500, "ledger_invariant_violation", detail)
