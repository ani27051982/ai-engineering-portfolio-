# Typed HTTP client for the llmobs API. The dashboard reads everything through this class over
# HTTP: it never imports the service and never opens Postgres, Redis or Kafka. Failures become
# ApiError with the HTTP status (None when the API could not be reached) and the API's detail.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from typing import Any
from urllib.parse import quote

import httpx


class ApiError(Exception):
    """A request to the API failed."""

    def __init__(self, message: str, status_code: int | None = None, detail: Any = None) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.detail = detail

    @property
    def unreachable(self) -> bool:
        return self.status_code is None

    @property
    def not_found(self) -> bool:
        return self.status_code == 404


class ObsClient:
    def __init__(self, base_url: str, *, timeout: float = 10.0, transport: httpx.BaseTransport | None = None) -> None:
        self.base_url = base_url.rstrip("/")
        self._client = httpx.Client(base_url=self.base_url, timeout=timeout, transport=transport)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> ObsClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        clean = {k: v for k, v in (params or {}).items() if v not in (None, "")}
        try:
            response = self._client.get(path, params=clean)
        except httpx.HTTPError as exc:
            raise ApiError(f"llmobs API unreachable at {self.base_url}: {exc}") from exc
        if response.status_code >= 400:
            try:
                detail = response.json().get("detail")
            except ValueError:
                detail = response.text[:200]
            raise ApiError(f"{path} answered {response.status_code}: {detail}", response.status_code, detail)
        return response.json()

    def ready(self) -> dict[str, Any]:
        try:
            response = self._client.get("/readyz")
        except httpx.HTTPError as exc:
            raise ApiError(f"llmobs API unreachable at {self.base_url}: {exc}") from exc
        return response.json() | {"http_status": response.status_code}

    def summary(self, window: str = "1h", group_by: str = "model", end: str | None = None) -> dict[str, Any]:
        return self._get("/v1/metrics/summary", {"window": window, "group_by": group_by, "end": end})

    def traces(
        self,
        route: str | None = None,
        app: str | None = None,
        model: str | None = None,
        status: str | None = None,
        min_latency_ms: float | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        return self._get(
            "/v1/traces",
            {
                "route": route,
                "app": app,
                "model": model,
                "status": status,
                "min_latency_ms": min_latency_ms,
                "limit": limit,
            },
        )["traces"]

    def trace(self, trace_id: str) -> dict[str, Any]:
        return self._get(f"/v1/traces/{quote(trace_id, safe='')}")

    def alerts(self, state: str | None = None) -> list[dict[str, Any]]:
        return self._get("/v1/alerts", {"state": state})["alerts"]

    def runs(self) -> list[dict[str, Any]]:
        return self._get("/v1/offline/runs")["runs"]

    def run(self, run_id: str) -> dict[str, Any]:
        return self._get(f"/v1/offline/runs/{quote(run_id, safe='')}")

    def compare(self, baseline: str, candidate: str) -> dict[str, Any]:
        return self._get("/v1/offline/compare", {"baseline": baseline, "candidate": candidate})
