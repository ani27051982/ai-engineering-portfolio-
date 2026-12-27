# Idempotency-Key handling for every mutating POST: claim the key, run the request once,
# store the response in the same database transaction as its effects, replay it later.
#
# Author: Animesh Kumar Dubey

"""Stripe-style idempotency keys.

A key is unique per (scope, key); the scope is the merchant the request acts for
(``@platform``, which no merchant id can be, for calls without one). The stored row holds
the method, the path and the SHA-256 of the canonical request body, a status (IN_PROGRESS or
COMPLETED), the response status and body, and expires 24 hours after it was created.

* First request: an IN_PROGRESS row is inserted (the unique constraint decides races), the
  request runs, and its response is written to the row in the SAME database transaction as
  the payment, postings and outbox rows. Either both commit or neither does.
* Same key, same request, completed: the stored status and body are replayed with the header
  ``Idempotent-Replayed: true``.
* Same key, different method, path or body: 422 ``idempotency_key_reused``.
* Same key while the first request is still running: 409 ``request_in_progress`` with
  ``Retry-After``.
* Crash recovery: a process that dies mid-request leaves an IN_PROGRESS row whose work was
  rolled back with its transaction. A running request renews its row (``_Heartbeat``), so a
  row that was not renewed for the lock timeout (30 s) has lost its owner, and a retry takes
  it over with a new lock token. The renewals prove that the process lives, not that the
  request gets on, so they stop after RENEW_FOR_TIMEOUTS lock timeouts (10 minutes) and a
  request that hangs loses its key too. The completing UPDATE checks the token, so even if
  the old request was only slow or cut off from the database, exactly one of the two commits.
* A deterministic 4xx outcome (validation, not found, illegal transition) is stored like a
  success and replayed. An unexpected 5xx releases the key so the client can retry.

Redis (optional) caches completed responses for the fast path; Postgres stays the source of
truth, so a Redis outage only costs a database read.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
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
# Far above the longest settlement file (about a minute for 50,000 rows, measured locally).
RENEW_FOR_TIMEOUTS = 20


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


class _Heartbeat:
    """Renews the key locks of this process's running requests every third of the lock timeout,
    so a slow request (a large settlement file) is not taken for a dead one, but for at most
    RENEW_FOR_TIMEOUTS lock timeouts. One daemon thread serves all requests; it starts with
    the first one and ends when none is left."""

    def __init__(self, store: Store, clock: Callable[[], datetime], lock_timeout_s: float) -> None:
        self.store = store
        self.clock = clock
        self.interval_s = lock_timeout_s / 3
        self.longest_s = lock_timeout_s * RENEW_FOR_TIMEOUTS
        self._lock = threading.Lock()
        self._running: dict[IdemTicket, float] = {}
        self._thread: threading.Thread | None = None

    @contextmanager
    def keep(self, ticket: IdemTicket) -> Iterator[None]:
        with self._lock:
            self._running[ticket] = time.monotonic()
            if self._thread is None:
                thread = threading.Thread(target=self._loop, name="idempotency-heartbeat", daemon=True)
                try:
                    thread.start()
                    self._thread = thread  # only now, so after a failure the next request tries again
                except RuntimeError as exc:  # out of threads: this request can do without
                    logger.warning("could not start the idempotency heartbeat: %s", exc)
        try:
            yield
        finally:
            with self._lock:
                self._running.pop(ticket, None)  # already gone if it ran for longest_s

    def _loop(self) -> None:
        while True:
            time.sleep(self.interval_s)
            with self._lock:
                now = time.monotonic()
                for ticket in [t for t, started in self._running.items() if now - started > self.longest_s]:
                    del self._running[ticket]
                    logger.warning(
                        "a request runs too long; its idempotency key is no longer renewed",
                        extra=log_fields(scope=ticket.scope, idempotency_key=ticket.key),
                    )
                if not self._running:
                    self._thread = None
                    return
                # A request that has only just started is left for the next round, half a
                # timeout away at most; normal requests are gone by then and cost nothing.
                old = now - self.interval_s / 2
                held = [(t.scope, t.key, t.lock_token) for t, started in self._running.items() if started <= old]
            if held:
                try:
                    self.store.idem_renew(held, self.clock())
                except Exception as exc:  # noqa: BLE001 - tried again in the next round
                    logger.warning("could not renew idempotency locks: %s", type(exc).__name__)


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
        self.heartbeat = _Heartbeat(store, clock, lock_timeout_s)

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
            with self.heartbeat.keep(ticket):
                status, body = run(ticket)
        except ProblemError as err:
            if 400 <= err.status < 500 and err.code not in ("request_in_progress",):
                # Deterministic client error: remember it, so a retry gets the same answer.
                text = to_json(problem_body(err))
                self.store.idem_complete(scope, key, ticket.lock_token, err.status, text, PROBLEM_JSON, self.clock())
                self._cache_put(req, err.status, text, PROBLEM_JSON, begin.expires_at)
                return StoredResponse(err.status, text, PROBLEM_JSON, headers=dict(err.headers))
            if err.code != "request_in_progress":
                self._release(ticket)
            raise
        except Exception:
            self._release(ticket)
            raise
        text = to_json(body)
        self._cache_put(req, status, text, JSON, begin.expires_at)
        return StoredResponse(status, text, JSON)

    def _release(self, ticket: IdemTicket) -> None:
        """Free the key after a server error, so a retry runs again. If the database is gone
        too, the caller still gets the first error and the key is free after the timeout."""
        try:
            self.store.idem_release(ticket.scope, ticket.key, ticket.lock_token)
        except Exception as exc:  # noqa: BLE001
            logger.warning("could not release an idempotency key: %s", type(exc).__name__)

    def _cache_put(
        self, req: IdemRequest, status: int, body: str, content_type: str, expires_at: datetime | None
    ) -> None:
        """Copy a just completed response to Redis until its row expires (best effort, after the commit)."""
        if self.cache is not None and expires_at is not None:
            self.cache.put(req, status, body, content_type, expires_at)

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
