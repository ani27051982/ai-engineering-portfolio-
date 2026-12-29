# Batching span exporter: a bounded queue that drops the oldest span when full (and counts the
# drop), batches by size or interval, and retries retryable failures with exponential backoff or as
# long as the collector's Retry-After says. When the collector stays away the batch goes back to the
# front of the queue, so an outage costs spans only once the queue is full.
#
# Transports: HttpTransport posts the batch to the collector's POST /v1/traces; InProcessTransport
# hands it to a collector object in the same process (tests, demo, offline runs).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from collections.abc import Callable
from typing import Any

import httpx

from llmobs import __version__

log = logging.getLogger("llmobs.sdk.exporter")


MAX_RETRY_AFTER_S = 60.0


class RetryableExportError(Exception):
    """The collector may accept the batch later (connection error, 429, 5xx)."""

    def __init__(self, message: str, retry_after_s: float = 0.0) -> None:
        super().__init__(message)
        self.retry_after_s = retry_after_s


class FatalExportError(Exception):
    """The collector refused the batch as a whole (400, 401); retrying would not help."""


class BatchTooLargeError(FatalExportError):
    """The collector refused the batch for its size (413); two halves may fit."""


def _retry_after(response: httpx.Response) -> float:
    text = response.headers.get("Retry-After", "").strip()
    return float(text) if text.isascii() and text.isdigit() else 0.0


class HttpTransport:
    def __init__(
        self, endpoint: str, api_key: str | None = None, *, timeout: float = 5.0, client: httpx.Client | None = None
    ) -> None:
        self.url = endpoint.rstrip("/") + "/v1/traces"
        headers = {"X-API-Key": api_key} if api_key else {}
        self._client = client or httpx.Client(timeout=timeout, headers=headers)
        if client is not None and api_key:
            self._client.headers["X-API-Key"] = api_key

    def send(self, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            response = self._client.post(self.url, json=payload)
        except httpx.HTTPError as exc:
            raise RetryableExportError(f"collector unreachable: {exc}") from exc
        if response.status_code == 429 or response.status_code >= 500:
            raise RetryableExportError(f"collector answered {response.status_code}", _retry_after(response))
        if response.status_code == 413:
            raise BatchTooLargeError("collector answered 413")
        if response.status_code >= 400:
            raise FatalExportError(f"collector refused the batch: {response.status_code} {response.text[:200]}")
        try:
            result = response.json()
        except ValueError:
            result = None
        if not isinstance(result, dict):  # a proxy's page, not the collector; sending again is harmless
            raise RetryableExportError("the answer is not the collector's JSON")
        return result

    def close(self) -> None:
        self._client.close()


class InProcessTransport:
    """Sends batches to an IngestService in the same process; no HTTP, same validation."""

    def __init__(self, ingest: Any, api_key: str = "in-process") -> None:
        self.ingest = ingest
        self.api_key = api_key

    def send(self, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            return self.ingest.ingest_batch(payload).to_dict()
        except Exception as exc:
            from llmobs.store.base import store_unavailable

            if store_unavailable(exc):
                raise RetryableExportError(f"store unavailable: {exc}") from exc
            raise

    def close(self) -> None:
        pass


class BatchSpanExporter:
    """Queue spans, send them in batches; never block or crash the instrumented application."""

    def __init__(
        self,
        transport: Any,
        *,
        service_name: str = "unknown-service",
        max_queue: int = 2048,
        max_batch: int = 256,
        flush_interval_s: float = 1.0,
        max_attempts: int = 4,
        backoff_s: float = 0.2,
        background: bool = True,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        if max_queue < 1 or max_batch < 1:
            raise ValueError("max_queue and max_batch must be positive")
        self.transport = transport
        self.resource = {"service.name": service_name, "sdk.name": "llmobs-python", "sdk.version": __version__}
        self.max_batch = max_batch
        self.flush_interval_s = flush_interval_s
        self.max_attempts = max_attempts
        self.backoff_s = backoff_s
        self._sleep = sleep
        # deque(maxlen) drops from the left (the oldest span) when a new one is appended to a full queue.
        self._queue: deque[dict[str, Any]] = deque(maxlen=max_queue)
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self.dropped = 0  # spans lost: queue overflow, refused batch, or not delivered at shutdown
        self.sent = 0  # spans the collector accepted or already had
        self.rejected = 0  # spans the collector rejected individually (schema errors)
        self._thread: threading.Thread | None = None
        if background:
            self._thread = threading.Thread(target=self._run, name="llmobs-exporter", daemon=True)
            self._thread.start()

    def export(self, span: dict[str, Any]) -> None:
        with self._lock:
            if len(self._queue) == self._queue.maxlen:
                self.dropped += 1
                if self.dropped == 1 or self.dropped % 1000 == 0:
                    log.warning("span queue full, dropping the oldest span", extra={"dropped_total": self.dropped})
            self._queue.append(span)
            full = len(self._queue) >= self.max_batch
        if full:
            self._wake.set()

    def queued(self) -> int:
        with self._lock:
            return len(self._queue)

    def flush(self) -> bool:
        """Send everything queued now, in batches (blocking). False when the collector stayed away: the
        spans it did not take are back at the front of the queue, for the next flush."""
        while True:
            with self._send_lock:  # one batch at a time, so shutdown() waits for the one on its way
                with self._lock:
                    if not self._queue:
                        return True
                    batch = [self._queue.popleft() for _ in range(min(self.max_batch, len(self._queue)))]
                left = self._send(batch)
                if left:
                    self._put_back(left)
                    return False

    def require_delivered(self) -> None:
        """ConnectionError unless every span reached the collector (demo and offline runs, whose numbers
        would otherwise be about spans nobody can see)."""
        missing = self.dropped + self.queued()
        if missing:
            raise ConnectionError(f"{missing} span(s) did not reach the collector")

    def shutdown(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=10)
        self.flush()
        with self._lock:
            lost = len(self._queue)
            self._queue.clear()
            self.dropped += lost
        if lost:
            log.error("collector unreachable at shutdown, spans dropped", extra={"spans": lost})
        self.transport.close()

    def _run(self) -> None:
        while not self._stop.is_set():
            self._wake.wait(self.flush_interval_s)
            self._wake.clear()
            try:
                if not self.flush():  # new spans must not turn an outage into a busy loop
                    self._pause(max(self.flush_interval_s, self.backoff_s * 2**self.max_attempts))
            except Exception:  # pragma: no cover - the loop must survive anything
                log.exception("exporter loop error")

    def _pause(self, seconds: float) -> None:
        if self._sleep is not None:
            self._sleep(seconds)
        elif self._stop.is_set():
            time.sleep(min(seconds, 0.5))  # the application is waiting in shutdown()
        else:
            self._stop.wait(seconds)

    def _put_back(self, spans: list[dict[str, Any]]) -> None:
        with self._lock:
            room = (self._queue.maxlen or 0) - len(self._queue)
            kept = spans[-room:] if room else []
            self._queue.extendleft(reversed(kept))
            lost = len(spans) - len(kept)
            self.dropped += lost
        if lost:
            log.warning("span queue full, dropping the oldest spans", extra={"spans": lost, "dropped_total": self.dropped})

    def _drop(self, spans: list[dict[str, Any]], message: str, error: Exception) -> None:
        self.dropped += len(spans)
        log.error(message, extra={"spans": len(spans), "error": str(error)})

    def _send(self, batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Send one batch; returns the spans the collector did not take although it may later."""
        payload = {"resource": self.resource, "spans": batch}
        for attempt in range(1, self.max_attempts + 1):
            try:
                result = self.transport.send(payload)
                rejected = result.get("rejected") or []
                first_errors = rejected[0].get("errors") if rejected else None
            except RetryableExportError as exc:
                extra = {"spans": len(batch), "attempt": attempt, "error": str(exc)}
                if attempt == self.max_attempts:
                    log.error("export failed after retries, spans stay queued", extra=extra)
                    return batch
                delay = max(self.backoff_s * (2 ** (attempt - 1)), min(exc.retry_after_s, MAX_RETRY_AFTER_S))
                log.warning("export failed, retrying", extra={**extra, "retry_in_s": delay})
                self._pause(delay)
            except BatchTooLargeError as exc:
                if len(batch) == 1:
                    self._drop(batch, "collector refused a span as too large, dropped", exc)
                    return []
                half = len(batch) // 2
                left = self._send(batch[:half])
                return left + batch[half:] if left else self._send(batch[half:])
            except FatalExportError as exc:
                self._drop(batch, "collector refused the batch, spans dropped", exc)
                return []
            except Exception as exc:  # never let a span or an odd answer reach the application
                self._drop(batch, "export failed for an unexpected reason, spans dropped", exc)
                return []
            else:
                self.rejected += len(rejected)
                self.sent += len(batch) - len(rejected)
                if rejected:
                    log.warning("collector rejected spans", extra={"rejected": len(rejected), "first_errors": first_errors})
                return []
        return batch
