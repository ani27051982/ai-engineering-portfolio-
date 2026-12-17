# Author: Animesh Kumar Dubey

"""Typed HTTP client for the eval harness read API (`python -m evalh serve`).

The dashboard reads the run history only through this class, over HTTP: it never imports the harness and
never opens the results store. Every method returns the JSON body the API sends; failures become
``ApiError`` with the HTTP status (``None`` when the API could not be reached) and the API's ``detail``.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import quote

import httpx

TOKEN_HEADER = "X-API-Token"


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


class EvalClient:
    """Calls the read-only endpoints. ``token`` is sent as X-API-Token when the API requires one."""

    def __init__(
        self,
        base_url: str,
        token: str | None = None,
        *,
        timeout: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        headers = {TOKEN_HEADER: token} if token else {}
        self._client = httpx.Client(
            base_url=self.base_url, timeout=timeout, headers=headers, transport=transport
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> EvalClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _get(self, path: str, params: dict[str, Any] | None = None, ok: tuple[int, ...] = (200,)) -> Any:
        query = {k: v for k, v in (params or {}).items() if v is not None and v != ""}
        try:
            response = self._client.get(path, params=query)
        except httpx.TimeoutException as exc:
            raise ApiError(f"the eval API at {self.base_url} did not answer in time") from exc
        except httpx.HTTPError as exc:
            raise ApiError(f"cannot reach the eval API at {self.base_url}: {exc}") from exc
        if response.status_code in ok:
            return response.json()
        try:
            detail = response.json().get("detail")
        except (ValueError, AttributeError):
            detail = response.text or None
        raise ApiError(_message(response.status_code, detail), response.status_code, detail)

    # ---- endpoints ----------------------------------------------------------------------
    def health(self) -> dict[str, Any]:
        """503 with ``status: unavailable``: the API is up but its store is not (a state, not an error)."""
        return self._get("/health", ok=(200, 503))

    def suites(self) -> list[dict[str, Any]]:
        return self._get("/suites")

    def suite(self, name: str) -> dict[str, Any]:
        return self._get(f"/suites/{_seg(name)}")

    def runs(
        self, suite: str | None = None, target: str | None = None, limit: int = 200
    ) -> list[dict[str, Any]]:
        return self._get("/runs", {"suite": suite, "target": target, "limit": limit})

    def run(self, run_id: str) -> dict[str, Any]:
        return self._get(f"/runs/{_seg(run_id)}")

    def case(self, run_id: str, case_id: str) -> dict[str, Any]:
        return self._get(f"/runs/{_seg(run_id)}/cases/{_seg(case_id)}")

    def trend(self, suite: str, target: str | None = None, last: int = 50) -> dict[str, Any]:
        return self._get("/trends", {"suite": suite, "target": target, "last": last})

    def case_trend(self, suite: str, target: str | None = None, last: int = 10) -> list[dict[str, Any]]:
        return self._get("/trends/cases", {"suite": suite, "target": target, "last": last})

    def diff(
        self,
        base: str,
        head: str,
        max_pass_rate_drop: float | None = None,
        max_judge_drop: float | None = None,
    ) -> dict[str, Any]:
        return self._get(
            "/diff",
            {
                "base": base,
                "head": head,
                "max_pass_rate_drop": max_pass_rate_drop,
                "max_judge_drop": max_judge_drop,
            },
        )


def _seg(value: str) -> str:
    """One path segment: run ids and case ids are [A-Za-z0-9_.-], but never trust that in a URL."""
    return quote(value, safe="")


def _message(status: int, detail: Any) -> str:
    if status == 401:
        return "the eval API rejected the token: enter the API token in the sidebar (401)"
    text = str(detail) if detail else "no detail"
    if status == 503:
        return f"the eval API is up but cannot read its run history: {text} (503)"
    return f"{text} ({status})"
