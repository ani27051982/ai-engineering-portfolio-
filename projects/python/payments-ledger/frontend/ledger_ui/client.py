# Typed HTTP client for the payments ledger API, used by every page of the UI.
#
# Author: Animesh Kumar Dubey

"""The UI talks to the ledger only through this class, over the public HTTP API: it never
imports the service's code or touches its stores. Failures become ``ApiError`` with the HTTP
status (``None`` when the API could not be reached) and the problem+json ``code``/``detail``."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any

import httpx

# A large settlement file takes minutes; every other call answers within the client's default.
RECONCILE_TIMEOUT_S = 180.0
FORGERY_COOKIE = "XSRF-TOKEN"


class ApiError(Exception):
    def __init__(self, message: str, status_code: int | None = None, code: str | None = None, body: Any = None) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code
        self.body = body

    @property
    def signed_out(self) -> bool:
        return self.status_code == 401

    @property
    def unreachable(self) -> bool:
        return self.status_code is None and self.code != "still_running"


class LedgerClient:
    """``person`` holds the browser's cookies of the sign-in gateway. With them the gateway
    knows who is asking; without sign-in there are none."""

    def __init__(
        self,
        base_url: str,
        *,
        person: Mapping[str, str] | None = None,
        timeout: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        person = person or {}
        headers = {}
        if person:
            headers["Cookie"] = "; ".join(f"{name}={value}" for name, value in person.items())
        if FORGERY_COOKIE in person:
            headers["X-XSRF-TOKEN"] = person[FORGERY_COOKIE]  # the gateway wants it with every change
        self._client = httpx.Client(base_url=self.base_url, headers=headers, timeout=timeout, transport=transport)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> LedgerClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _request(self, method: str, path: str, *, ok: tuple[int, ...] = (200,), **kwargs: Any) -> Any:
        try:
            response = self._client.request(method, path, **kwargs)
        except httpx.TimeoutException as exc:
            raise ApiError(f"the ledger API at {self.base_url} did not answer in time") from exc
        except httpx.HTTPError as exc:
            raise ApiError(f"cannot reach the ledger API at {self.base_url}: {exc}") from exc
        if response.status_code in ok:
            return response.json() if response.content else None
        try:
            body = response.json()
            code, detail = body.get("code"), body.get("detail") or body.get("title")
        except (ValueError, AttributeError):
            body, code, detail = None, None, response.text or None
        raise ApiError(f"HTTP {response.status_code}: {detail or 'request failed'}", response.status_code, code, body)

    # ---- reads ------------------------------------------------------------------------------
    def me(self) -> dict[str, Any]:
        return self._request("GET", "/v1/me")

    def ready(self) -> dict[str, Any]:
        return self._request("GET", "/readyz", ok=(200, 503))

    def payments(self, state: str | None = None, merchant_id: str | None = None, limit: int = 200) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit}
        if state:
            params["state"] = state
        if merchant_id:
            params["merchant_id"] = merchant_id
        return self._request("GET", "/v1/payments", params=params)

    def payment(self, payment_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/payments/{payment_id}")

    def transaction(self, tx_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/ledger/transactions/{tx_id}")

    def trial_balance(self) -> dict[str, Any]:
        return self._request("GET", "/v1/ledger/trial-balance")

    def account(self, account_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/accounts/{account_id}")

    def balance(self, account_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/accounts/{account_id}/balance")

    def postings(self, account_id: str, limit: int = 50) -> dict[str, Any]:
        return self._request("GET", f"/v1/accounts/{account_id}/postings", params={"limit": limit})

    def reconciliation(self, rec_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/reconciliations/{rec_id}")

    # ---- writes -----------------------------------------------------------------------------
    def reconcile(self, csv_bytes: bytes, idempotency_key: str | None = None) -> tuple[dict[str, Any], bool]:
        """Upload a settlement file. The default key is derived from the file's hash, so a
        double click (or a retry after a timeout) replays instead of running twice.
        Returns (report, replayed)."""
        key = idempotency_key or "ui-recon-" + hashlib.sha256(csv_bytes).hexdigest()[:40]
        try:
            response = self._client.post(
                "/v1/reconciliations",
                content=csv_bytes,
                headers={"Content-Type": "text/csv", "Idempotency-Key": key},
                timeout=httpx.Timeout(RECONCILE_TIMEOUT_S, connect=10.0),
            )
        except httpx.ReadTimeout as exc:
            raise ApiError(
                f"The API is still working on this file after {RECONCILE_TIMEOUT_S:g} s. "
                "Press Reconcile again in a minute: the same file never settles twice.",
                code="still_running",
            ) from exc
        except httpx.HTTPError as exc:
            raise ApiError(f"cannot reach the ledger API at {self.base_url}: {exc}") from exc
        if response.status_code in (200, 201):
            replayed = response.status_code == 200 or response.headers.get("Idempotent-Replayed") == "true"
            return response.json(), replayed
        try:
            body = response.json()
        except ValueError:
            body = {}
        detail = body.get("detail") or response.text
        if body.get("line"):
            detail = f"{detail} (line {body['line']})"
        raise ApiError(f"HTTP {response.status_code}: {detail}", response.status_code, body.get("code"), body)
