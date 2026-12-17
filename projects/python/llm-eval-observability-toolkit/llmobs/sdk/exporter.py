# Batching span exporter: a bounded queue that drops the oldest span when full (and counts the
# drop), batches by size or interval, and retries retryable failures with exponential backoff.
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


class RetryableExportError(Exception):
    """The collector may accept the batch later (connection error, 429, 5xx)."""


class FatalExportError(Exception):
    """The collector refused the batch as a whole (400, 401, 413); retrying would not help."""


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
            raise RetryableExportError(f"collector answered {response.status_code}")
        if response.status_code >= 400:
            raise FatalExportError(f"collector refused the batch: {response.status_code} {response.text[:200]}")
        return response.json()

    def close(self) -> None:
        self._client.close()


class InProcessTransport:
    """Sends batches to an IngestService in the same process; no HTTP, same validation."""

    def __init__(self, ingest: Any, api_key: str = "in-process") -> None:
        self.ingest = ingest
        self.api_key = api_key

    def send(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self.ingest.ingest_batch(payload).to_dict()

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
        sleep: Callable[[float], None] = time.sleep,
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
        self.dropped = 0  # spans lost: queue overflow, or retries exhausted, or refused batch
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

    def flush(self) -> None:
        """Send everything queued now, in batches (blocking)."""
        while True:
            with self._lock:
                if not self._queue:
                    return
                batch = [self._queue.popleft() for _ in range(min(self.max_batch, len(self._queue)))]
            self._send(batch)

    def shutdown(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=10)
        self.flush()
        self.transport.close()

    def _run(self) -> None:
        while not self._stop.is_set():
            self._wake.wait(self.flush_interval_s)
            self._wake.clear()
            try:
                self.flush()
            except Exception:  # pragma: no cover - the loop must survive anything
                log.exception("exporter loop error")

    def _send(self, batch: list[dict[str, Any]]) -> None:
        payload = {"resource": self.resource, "spans": batch}
        with self._send_lock:
            for attempt in range(1, self.max_attempts + 1):
                try:
                    result = self.transport.send(payload)
                except RetryableExportError as exc:
                    if attempt == self.max_attempts:
                        self.dropped += len(batch)
                        log.error(
                            "export failed after retries, spans dropped",
                            extra={"spans": len(batch), "attempts": attempt, "error": str(exc)},
                        )
                        return
                    delay = self.backoff_s * (2 ** (attempt - 1))
                    log.warning("export failed, retrying", extra={"attempt": attempt, "retry_in_s": delay, "error": str(exc)})
                    self._sleep(delay)
                    continue
                except FatalExportError as exc:
                    self.dropped += len(batch)
                    log.error("collector refused the batch, spans dropped", extra={"spans": len(batch), "error": str(exc)})
                    return
                rejected = result.get("rejected") or []
                self.rejected += len(rejected)
                self.sent += len(batch) - len(rejected)
                if rejected:
                    log.warning(
                        "collector rejected spans", extra={"rejected": len(rejected), "first_errors": rejected[0].get("errors")}
                    )
                return
