# Author: Animesh Kumar Dubey

"""Typed HTTP client for the model serving gateway.

The UI talks to the gateway only through this class, over the public HTTP API: it never
imports the gateway's code and never touches its stores. Every method returns the JSON body
the gateway sends; failures become ``ApiError`` with the HTTP status (``None`` when the
gateway could not be reached) and the gateway's ``detail``.
"""

from __future__ import annotations

from typing import Any

import httpx

ADMIN_HEADER = "X-Admin-Token"


class ApiError(Exception):
    """A request to the gateway failed."""

    def __init__(self, message: str, status_code: int | None = None, detail: Any = None) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.detail = detail

    @property
    def unreachable(self) -> bool:
        return self.status_code is None


class GatewayClient:
    """Calls the gateway's public and admin endpoints."""

    def __init__(
        self,
        base_url: str,
        admin_token: str | None = None,
        *,
        timeout: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.admin_token = admin_token or None
        self._client = httpx.Client(base_url=self.base_url, timeout=timeout, transport=transport)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> GatewayClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ---- plumbing -----------------------------------------------------------------
    def _request(
        self,
        method: str,
        path: str,
        *,
        admin: bool = False,
        json: Any = None,
        ok: tuple[int, ...] = (200,),
    ) -> Any:
        sent: dict[str, str] = {}
        if admin:
            if not self.admin_token:
                raise ApiError("an admin token is needed for this page", status_code=401)
            sent[ADMIN_HEADER] = self.admin_token
        try:
            response = self._client.request(method, path, json=json, headers=sent)
        except httpx.TimeoutException as exc:
            raise ApiError(f"the gateway at {self.base_url} did not answer in time") from exc
        except httpx.HTTPError as exc:
            raise ApiError(f"cannot reach the gateway at {self.base_url}: {exc}") from exc
        if response.status_code in ok:
            return response.json() if response.content else None
        detail: Any
        try:
            detail = response.json().get("detail")
        except (ValueError, AttributeError):
            detail = response.text or None
        raise ApiError(_message(response.status_code, detail), response.status_code, detail)

    # ---- public endpoints ---------------------------------------------------------
    def health(self) -> dict[str, Any]:
        """Router state. 503 with ``status: no_model`` is a state, not an error."""
        return self._request("GET", "/health", ok=(200, 503))

    def predict(self, features: list[float], request_id: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {"features": features}
        if request_id:
            body["request_id"] = request_id  # not as a header: those hold ASCII only
        return self._request("POST", "/predict", json=body)

    def metrics_text(self) -> str:
        try:
            response = self._client.get("/metrics")
        except httpx.HTTPError as exc:
            raise ApiError(f"cannot reach the gateway at {self.base_url}: {exc}") from exc
        if response.status_code != 200:
            raise ApiError(_message(response.status_code, response.text), response.status_code)
        return response.text

    # ---- admin endpoints ----------------------------------------------------------
    def router(self) -> dict[str, Any]:
        return self._request("GET", "/admin/router", admin=True)

    def configure_router(
        self,
        *,
        candidate_version: str | None = None,
        mode: str | None = None,
        canary_percent: float | None = None,
        clear_candidate: bool = False,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"clear_candidate": clear_candidate}
        if candidate_version is not None:
            body["candidate_version"] = candidate_version
        if mode is not None:
            body["mode"] = mode
        if canary_percent is not None:
            body["canary_percent"] = canary_percent
        return self._request("POST", "/admin/router", admin=True, json=body)

    def compare(self) -> dict[str, Any]:
        return self._request("GET", "/admin/compare", admin=True)

    def reset_compare(self) -> dict[str, Any]:
        return self._request("POST", "/admin/compare/reset", admin=True)

    def promote(self, expected_production: str | None = None) -> dict[str, Any]:
        """``expected_production``: the version the admin saw; 409 if it is another one now."""
        body = {"expected_production": expected_production}
        return self._request("POST", "/admin/promote", admin=True, json=body)

    def rollback(self, expected_production: str | None = None) -> dict[str, Any]:
        body = {"expected_production": expected_production}
        return self._request("POST", "/admin/rollback", admin=True, json=body)

    def models(self) -> dict[str, Any]:
        return self._request("GET", "/admin/models", admin=True)


def _message(status: int, detail: Any) -> str:
    if status == 401:
        return "the gateway rejected the admin token (401)"
    if status == 503 and isinstance(detail, str) and "ADMIN_TOKEN" in detail:
        return "the admin API is disabled on the gateway: set ADMIN_TOKEN there (503)"
    if isinstance(detail, dict):
        text = detail.get("message") or str(detail)
    else:
        text = str(detail) if detail else "no detail"
    return f"{text} ({status})"
