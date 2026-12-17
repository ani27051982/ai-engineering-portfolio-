# Idempotency-Key handling for every mutating POST: claim the key, run the request once,
# store the response in the same database transaction as its effects, replay it later.
#
# Author: Animesh Kumar Dubey

"""Stripe-style idempotency keys.

A key is unique per (scope, key); the scope is the merchant the request acts for
(``platform`` for calls without one). The stored row holds the method, the path and the
SHA-256 of the canonical request body, a status (IN_PROGRESS or COMPLETED), the response
status and body, and expires 24 hours after it was created.

* First request: an IN_PROGRESS row is inserted (the unique constraint decides races), the
  request runs, and its response is written to the row in the SAME database transaction as
  the payment, postings and outbox rows. Either both commit or neither does.
* Same key, same request, completed: the stored status and body are replayed with the header
  ``Idempotent-Replayed: true``.
* Same key, different method, path or body: 422 ``idempotency_key_reused``.
* Same key while the first request is still running: 409 ``request_in_progress`` with
  ``Retry-After``.
* Crash recovery: a process that dies mid-request leaves an IN_PROGRESS row whose work was
  rolled back with its transaction. After the lock timeout (30 s) a retry takes the row over
  with a new lock token. The completing UPDATE checks the token, so if the old request was
  only slow, not dead, exactly one of the two commits and the other rolls back.
* A deterministic 4xx outcome (validation, not found, illegal transition) is stored like a
  success and replayed. An unexpected 5xx releases the key so the client can retry.

Redis (optional) caches completed responses for the fast path; Postgres stays the source of
truth, so a Redis outage only costs a database read.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from .errors import ProblemError
from .jsonutil import request_hash, to_json
from .logging_setup import log_fields
from .metrics import Metrics
from .store.base import IdemRequest, Store

logger = logging.getLogger(__name__)

HEADER = "Idempotency-Key"
REPLAYED_HEADER = "Idempotent-Replayed"
MAX_KEY_LENGTH = 255
JSON = "application/json"
PROBLEM_JSON = "application/problem+json"


@dataclass(frozen=True)
class IdemTicket:
    """Proof that this request owns the key; passed into the unit of work that completes it."""

    scope: str
    key: str
    lock_token: str


@dataclass(frozen=True)
class StoredResponse:
    status: int
    body: str
    content_type: str
    replayed: bool = False
    headers: dict[str, str] | None = None


def validate_key(key: str | None) -> str:
    if key is None or key == "":
        raise ProblemError(400, "missing_idempotency_key", f"every mutating POST needs an {HEADER} header")
    if len(key) > MAX_KEY_LENGTH or not key.isprintable():
        raise ProblemError(400, "validation_error", f"{HEADER} must be 1 to {MAX_KEY_LENGTH} printable characters")
    return key


class IdempotencyExecutor:
    """Runs one mutating request under its Idempotency-Key."""

    def __init__(
        self,
        store: Store,
        metrics: Metrics,
        clock: Callable[[], datetime],
        lock_timeout_s: float,
        ttl_s: int,
        cache: Any = None,
    ) -> None:
        self.store = store
        self.metrics = metrics
        self.clock = clock
        self.lock_timeout_s = lock_timeout_s
        self.ttl_s = ttl_s
        self.cache = cache  # RedisIdempotencyCache or None

    def execute(
        self,
        *,
        scope: str,
        key: str,
        method: str,
        path: str,
        raw_body: bytes,
        run: Callable[[IdemTicket], tuple[int, dict[str, Any]]],
        problem_body: Callable[[ProblemError], dict[str, Any]],
    ) -> StoredResponse:
        req = IdemRequest(scope, key, method, path, request_hash(raw_body))
        cached = self.cache.get(req) if self.cache is not None else None
        if cached is not None:
            if (cached["method"], cached["path"], cached["request_hash"]) != (method, path, req.request_hash):
                self._conflict("idempotency_key_reused")
                raise self._reused(req)
            return self._replay(req, cached["status"], cached["body"], cached["content_type"], "redis")

        begin = self.store.idem_begin(req, self.clock(), self.lock_timeout_s, self.ttl_s)
        if begin.outcome == "replay" and begin.record is not None:
            rec = begin.record
            if self.cache is not None:
                self.cache.put(
                    req, rec.response_status or 200, rec.response_body or "", rec.content_type or JSON, rec.expires_at
                )
            return self._replay(
                req, rec.response_status or 200, rec.response_body or "", rec.content_type or JSON, "store"
            )
        if begin.outcome == "mismatch":
            self._conflict("idempotency_key_reused")
            raise self._reused(req)
        if begin.outcome == "in_progress":
            self._conflict("request_in_progress")
            err = ProblemError(
                409,
                "request_in_progress",
                "a request with this Idempotency-Key is still running; retry after a moment",
                retry_after_s=begin.retry_after_s,
            )
            err.headers["Retry-After"] = str(begin.retry_after_s)
            raise err
        if begin.takeover:
            logger.warning(
                "idempotency key taken over after lock timeout",
                extra=log_fields(scope=scope, idempotency_key=key, path=path),
            )
        ticket = IdemTicket(scope, key, begin.lock_token or "")
        try:
            status, body = run(ticket)
        except ProblemError as err:
            if 400 <= err.status < 500 and err.code not in ("request_in_progress",):
                # Deterministic client error: remember it, so a retry gets the same answer.
                text = to_json(problem_body(err))
                self.store.idem_complete(scope, key, ticket.lock_token, err.status, text, PROBLEM_JSON, self.clock())
                self._cache_put(req, err.status, text, PROBLEM_JSON)
                return StoredResponse(err.status, text, PROBLEM_JSON, headers=dict(err.headers))
            if err.code != "request_in_progress":
                self.store.idem_release(scope, key, ticket.lock_token)
            raise
        except Exception:
            self.store.idem_release(scope, key, ticket.lock_token)
            raise
        text = to_json(body)
        self._cache_put(req, status, text, JSON)
        return StoredResponse(status, text, JSON)

    def _cache_put(self, req: IdemRequest, status: int, body: str, content_type: str) -> None:
        """Copy a just completed response to Redis (best effort, after the commit)."""
        if self.cache is not None:
            self.cache.put(req, status, body, content_type, self.clock() + timedelta(seconds=self.ttl_s))

    def _replay(self, req: IdemRequest, status: int, body: str, content_type: str, source: str) -> StoredResponse:
        self.metrics.inc("ledger_idempotent_replays_total", source=source)
        logger.info(
            "idempotent replay",
            extra=log_fields(scope=req.scope, idempotency_key=req.key, path=req.path, status=status, source=source),
        )
        return StoredResponse(status, body, content_type, replayed=True)

    def _conflict(self, reason: str) -> None:
        self.metrics.inc("ledger_idempotency_conflicts_total", reason=reason)

    @staticmethod
    def _reused(req: IdemRequest) -> ProblemError:
        logger.warning(
            "idempotency key reused with a different request",
            extra=log_fields(scope=req.scope, idempotency_key=req.key, path=req.path),
        )
        return ProblemError(
            422, "idempotency_key_reused", "this Idempotency-Key was already used with a different method, path or body"
        )
