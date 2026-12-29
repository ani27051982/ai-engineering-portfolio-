# Typed HTTP client for the regrag API; the UI reaches the assistant only through this class.
#
# Author: Animesh Kumar Dubey

"""``RagClient`` wraps the API's endpoints. Every method returns the JSON body; failures raise
``ApiError`` with the HTTP status (``None`` when the API could not be reached) and the API's
``detail`` message."""

from __future__ import annotations

from typing import Any
from urllib.parse import quote

import httpx

KEY_HEADER = "X-API-Key"


class ApiError(Exception):
    def __init__(self, message: str, status_code: int | None = None, detail: Any = None) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.detail = detail

    @property
    def unreachable(self) -> bool:
        return self.status_code is None


class RagClient:
    def __init__(
        self,
        base_url: str,
        api_key: str | None = None,
        *,
        timeout: float = 60.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        headers = {KEY_HEADER: api_key} if api_key else {}
        self._client = httpx.Client(base_url=self.base_url, timeout=timeout, headers=headers, transport=transport)

    def close(self) -> None:
        self._client.close()

    def _call(
        self, method: str, path: str, *, json: Any = None, params: dict | None = None, ok: tuple[int, ...] = (200, 201)
    ) -> Any:
        query = {k: v for k, v in (params or {}).items() if v not in (None, "")}
        try:
            r = self._client.request(method, path, json=json, params=query)
        except httpx.TimeoutException as exc:
            raise ApiError(f"the API at {self.base_url} did not answer in time") from exc
        except httpx.HTTPError as exc:
            raise ApiError(f"cannot reach the API at {self.base_url}") from exc
        if r.status_code in ok:
            return r.json()
        try:
            detail = r.json().get("detail")
        except (ValueError, AttributeError):
            detail = r.text or None
        if isinstance(detail, list):  # validation errors: one line each
            detail = "; ".join(f"{'.'.join(map(str, e.get('loc', [])))}: {e.get('msg')}" for e in detail)
        raise ApiError(f"HTTP {r.status_code}: {detail}", r.status_code, detail)

    # ---- endpoints ----------------------------------------------------------------------

    def health(self) -> dict:
        return self._call("GET", "/healthz")

    def documents(self, as_of: str | None = None) -> list[dict]:
        return self._call("GET", "/v1/documents", params={"as_of": as_of})

    def section(self, doc_id: str, version: str, section: str) -> dict:
        path = f"/v1/documents/{quote(doc_id)}/versions/{quote(version)}/sections/{quote(section)}"
        return self._call("GET", path)

    def ask(self, question: str, as_of: str | None = None, mode: str | None = None) -> dict:
        body = {"question": question}
        if as_of:
            body["as_of"] = as_of
        if mode:
            body["mode"] = mode
        return self._call("POST", "/v1/ask", json=body)

    def search(self, query: str, k: int = 10, mode: str = "hybrid", as_of: str | None = None) -> dict:
        body: dict[str, Any] = {"query": query, "k": k, "mode": mode}
        if as_of:
            body["as_of"] = as_of
        return self._call("POST", "/v1/search", json=body)

    def audit(self, request_id: str) -> dict:
        return self._call("GET", f"/v1/audit/{quote(request_id)}")

    def recent_audit(self, limit: int = 20) -> list[dict]:
        return self._call("GET", "/v1/audit", params={"limit": limit})

    def stats(self) -> dict:
        return self._call("GET", "/v1/stats")

    def run_eval(self, config: str = "good", k: int = 5) -> dict:
        return self._call("POST", "/v1/eval/run", json={"config": config, "k": k, "include_items": True})
