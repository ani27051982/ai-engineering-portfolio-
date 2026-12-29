# Author: Animesh Kumar Dubey

"""Typed HTTP client for the GraphRAG knowledge assistant API (``uvicorn graphrag_kb.api:get_app``).

The UI reaches the knowledge graph only through this class, over HTTP: it never imports
``graphrag_kb`` and never opens the graph store. Each method returns the JSON body the API sends;
failures become ``ApiError`` with the HTTP status (``None`` when the API could not be reached) and a
message built from FastAPI's ``detail``.
"""

from __future__ import annotations

from typing import Any, Literal
from urllib.parse import quote

import httpx

KEY_HEADER = "X-API-Key"
Mode = Literal["auto", "naive", "local", "global"]
MODES: tuple[Mode, ...] = ("auto", "naive", "local", "global")
READ_TIMEOUT_S = 30.0
# questions, uploads and index runs wait for a model; the API gives one model call up to 180 s
MODEL_TIMEOUT_S = 300.0


class ApiError(Exception):
    """A request to the API failed."""

    def __init__(
        self, message: str, status_code: int | None = None, detail: Any = None, *, timed_out: bool = False
    ) -> None:
        super().__init__(message)
        self.timed_out = timed_out
        self.message = message
        self.status_code = status_code
        self.detail = detail

    @property
    def unreachable(self) -> bool:
        return self.status_code is None and not self.timed_out

    @property
    def not_found(self) -> bool:
        return self.status_code == 404


def detail_message(detail: Any) -> str:
    """FastAPI's ``detail``: a string, or a list of validation errors with ``loc`` and ``msg``."""
    if isinstance(detail, str):
        return detail
    if isinstance(detail, list):
        parts = []
        for item in detail:
            if isinstance(item, dict):
                loc = [str(p) for p in item.get("loc", []) if p not in ("body", "query", "path")]
                msg = str(item.get("msg", "invalid value"))
                parts.append(f"{'.'.join(loc)}: {msg}" if loc else msg)
        if parts:
            return "; ".join(parts)
    return "unexpected error"


def _message(status: int, detail: Any) -> str:
    text = detail_message(detail) if detail is not None else ""
    if status == 401:
        return f"{text or 'unauthorised'}. Set the API key in the sidebar (one of KG_API_KEYS)."
    if status == 429:
        return "Rate limit exceeded: wait a minute and try again."
    return f"HTTP {status}: {text}" if text else f"HTTP {status}"


class KnowledgeClient:
    """Calls the API. ``api_key`` is sent as X-API-Key; only document writes and re-indexing need it."""

    def __init__(
        self,
        base_url: str,
        api_key: str | None = None,
        *,
        timeout: float = READ_TIMEOUT_S,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        headers = {KEY_HEADER: api_key} if api_key else {}
        self._client = httpx.Client(base_url=self.base_url, timeout=timeout, headers=headers, transport=transport)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> KnowledgeClient:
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
        timeout: float | None = None,
    ) -> httpx.Response:
        query = {k: v for k, v in (params or {}).items() if v is not None and v != ""}
        try:
            response = self._client.request(
                method, path, params=query, json=json, timeout=httpx.USE_CLIENT_DEFAULT if timeout is None else timeout
            )
        except httpx.ConnectTimeout as exc:
            raise ApiError(f"cannot reach the API at {self.base_url}: {exc}") from exc
        except httpx.TimeoutException as exc:
            raise ApiError(f"the API at {self.base_url} did not answer in time", timed_out=True) from exc
        except httpx.HTTPError as exc:
            raise ApiError(f"cannot reach the API at {self.base_url}: {exc}") from exc
        if response.status_code in ok:
            return response
        try:
            detail = response.json().get("detail")
        except (ValueError, AttributeError):
            detail = response.text or None
        raise ApiError(_message(response.status_code, detail), response.status_code, detail)

    # ---- reads ---------------------------------------------------------------------------
    def ready(self) -> dict[str, Any]:
        """GET /readyz. 503 (the store is down) is a state the UI shows, so its body is returned too."""
        return self._send("GET", "/readyz", ok=(200, 503)).json()

    def documents(self) -> list[dict[str, Any]]:
        return self._send("GET", "/documents").json()

    def entities(self, q: str = "", entity_type: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        return self._send("GET", "/entities", params={"q": q, "type": entity_type, "limit": limit}).json()

    def entity(self, entity_id: str) -> dict[str, Any]:
        return self._send("GET", f"/entities/{quote(entity_id, safe='')}").json()

    def communities(self, level: int | None = None) -> list[dict[str, Any]]:
        return self._send("GET", "/communities", params={"level": level}).json()

    def community(self, community_id: str) -> dict[str, Any]:
        return self._send("GET", f"/communities/{quote(community_id, safe='')}").json()

    def evaluation(self) -> dict[str, Any] | None:
        """GET /evaluation, or ``None`` when the API has no evaluation report (404)."""
        response = self._send("GET", "/evaluation", ok=(200, 404))
        return response.json() if response.status_code == 200 else None

    # ---- questions -----------------------------------------------------------------------
    def query(self, question: str, mode: Mode = "auto") -> dict[str, Any]:
        """POST /query. The answer cache's X-Cache header is added to the body as ``cache``."""
        response = self._send("POST", "/query", json={"question": question, "mode": mode}, timeout=MODEL_TIMEOUT_S)
        return {**response.json(), "cache": response.headers.get("X-Cache")}

    # ---- writes (X-API-Key) --------------------------------------------------------------
    def add_document(self, content: str, doc_id: str | None = None, source: str = "web-ui") -> dict[str, Any]:
        """POST /documents: 201 indexed in the request, 202 queued on Kafka, 200 unchanged."""
        body: dict[str, Any] = {"content": content, "source": source}
        if doc_id:
            body["doc_id"] = doc_id
        response = self._send("POST", "/documents", json=body, ok=(200, 201, 202), timeout=MODEL_TIMEOUT_S)
        return {**response.json(), "http_status": response.status_code}

    def reindex(self, mode: Literal["incremental", "full"] = "incremental") -> dict[str, Any]:
        return self._send("POST", "/index", json={"mode": mode}, timeout=MODEL_TIMEOUT_S).json()
