# Author: Animesh Kumar Dubey

"""HTTP client for the text-to-SQL analytics API (``uvicorn --factory sqlagent.api:app_from_env``).

The UI reaches the warehouse only through this class, over HTTP: it never imports ``sqlagent``
and never opens a database. Each method returns the JSON body the API sends; failures become
``ApiError`` with the HTTP status (``None`` when the API could not be reached) and a message built
from FastAPI's ``detail``.

Identity headers: ``X-API-Key`` when the API runs with SQLAGENT_API_KEYS (the key decides the store
region a caller may see), ``X-User-Id`` for history and feedback, and ``X-Tenant`` (a store region)
which the API honours only in its open development mode.
"""

from __future__ import annotations

from typing import Any, Literal

import httpx

Rating = Literal["up", "down"]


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


def detail_message(detail: Any) -> str:
    """FastAPI's ``detail``: a string, or a list of validation errors with ``loc`` and ``msg``."""
    if isinstance(detail, str):
        return detail
    if isinstance(detail, list):
        parts = []
        for item in detail:
            if isinstance(item, dict):
                loc = [str(p) for p in item.get("loc", []) if p not in ("body", "query", "path", "header")]
                msg = str(item.get("msg", "invalid value"))
                parts.append(f"{'.'.join(loc)}: {msg}" if loc else msg)
        if parts:
            return "; ".join(parts)
    return "unexpected error"


def _message(status: int, detail: Any, retry_after: str | None) -> str:
    text = detail_message(detail) if detail is not None else ""
    if status == 401:
        return f"{text or 'unauthorised'}. Set the API key in the sidebar (one of SQLAGENT_API_KEYS)."
    if status == 429:
        wait = f" in {retry_after} s" if retry_after else ""
        return f"Rate limit exceeded: try again{wait}."
    return f"HTTP {status}: {text}" if text else f"HTTP {status}"


def identity_headers(api_key: str | None, user_id: str | None, tenant: str | None) -> dict[str, str]:
    headers: dict[str, str] = {}
    if api_key:
        headers["X-API-Key"] = api_key
    if user_id:
        headers["X-User-Id"] = user_id
    if tenant:
        headers["X-Tenant"] = tenant
    return headers


class AnalyticsClient:
    def __init__(
        self,
        base_url: str,
        api_key: str | None = None,
        user_id: str | None = None,
        tenant: str | None = None,
        *,
        timeout: float = 60.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._client = httpx.Client(
            base_url=self.base_url,
            timeout=timeout,
            headers=identity_headers(api_key, user_id, tenant),
            transport=transport,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> AnalyticsClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _send(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,
        ok: tuple[int, ...] = (200,),
    ) -> httpx.Response:
        try:
            response = self._client.request(method, path, params=params, json=json)
        except httpx.TimeoutException as exc:
            raise ApiError(f"the API at {self.base_url} did not answer in time") from exc
        except httpx.HTTPError as exc:
            raise ApiError(f"cannot reach the API at {self.base_url}: {exc}") from exc
        if response.status_code in ok:
            return response
        try:
            detail = response.json().get("detail")
        except (ValueError, AttributeError):
            detail = response.text or None
        raise ApiError(
            _message(response.status_code, detail, response.headers.get("Retry-After")),
            response.status_code,
            detail,
        )

    # ---- reads ---------------------------------------------------------------------------
    def ready(self) -> dict[str, Any]:
        """GET /readyz. A 503 (warehouse, store or index down) is a state the UI shows, so its body is returned."""
        return self._send("GET", "/readyz", ok=(200, 503)).json()

    def schema(self) -> dict[str, Any]:
        """GET /schema: the semantic layer, warehouse row counts, low-cardinality values and examples."""
        return self._send("GET", "/schema").json()

    def history(self, limit: int = 50) -> list[dict[str, Any]]:
        """GET /history: this user's questions, newest first (from the query log the audit worker writes)."""
        return self._send("GET", "/history", params={"limit": limit}).json()["items"]

    def evaluation(self) -> dict[str, Any] | None:
        """GET /evaluation, or ``None`` when no evaluation has been run (404)."""
        response = self._send("GET", "/evaluation", ok=(200, 404))
        return response.json() if response.status_code == 200 else None

    # ---- actions -------------------------------------------------------------------------
    def ask(self, question: str) -> dict[str, Any]:
        """POST /ask. Every outcome (answered, empty, refused, blocked, error) is a 200 with a status."""
        response = self._send("POST", "/ask", json={"question": question})
        body = response.json()
        remaining = response.headers.get("X-RateLimit-Remaining")
        if remaining is not None:
            body["rate_limit_remaining"] = int(remaining)
        return body

    def feedback(
        self, query_id: str, rating: Rating, corrected_sql: str | None = None, comment: str | None = None
    ) -> dict[str, Any]:
        """POST /feedback: 202 queued on Kafka, 201 recorded directly (no broker configured)."""
        body: dict[str, Any] = {"query_id": query_id, "rating": rating}
        if corrected_sql and corrected_sql.strip():
            body["corrected_sql"] = corrected_sql.strip()
        if comment and comment.strip():
            body["comment"] = comment.strip()
        response = self._send("POST", "/feedback", json=body, ok=(201, 202))
        return {**response.json(), "http_status": response.status_code}
