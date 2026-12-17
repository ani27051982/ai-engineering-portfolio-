# Author: Animesh Kumar Dubey

"""Settings, cached reads and the sidebar shared by every page.

The API key, user id and store region live in this browser session's ``st.session_state``: they
are never written to disk, logged or baked into the image. Reads are cached for a few seconds per
(API, identity, call, arguments); the cache key holds a hash of the API key, never the key itself
(``st.cache_data`` does not hash arguments whose name starts with an underscore). Questions are
never cached here: the API has its own result cache and reports hits in ``cache_hit``.
"""

from __future__ import annotations

import hashlib
import os
from typing import Any

import streamlit as st

from .client import AnalyticsClient, ApiError

DEFAULT_API_BASE_URL = "http://localhost:8000"
KEY_STATE = "api_key"
USER_STATE = "user_id"
TENANT_STATE = "tenant"
ANSWER_STATE = "last_answer"
DEFAULT_USER = "analyst"
REGIONS = ("North", "South", "East", "West")
READ_TTL_S = 15
HISTORY_TTL_S = 5


def api_base_url() -> str:
    return os.environ.get("API_BASE_URL", DEFAULT_API_BASE_URL).rstrip("/")


def api_key() -> str:
    return str(st.session_state.get(KEY_STATE, "") or "")


def user_id() -> str:
    return str(st.session_state.get(USER_STATE, "") or DEFAULT_USER).strip() or DEFAULT_USER


def tenant() -> str:
    value = str(st.session_state.get(TENANT_STATE, "") or "")
    return value if value in REGIONS else ""


def identity() -> tuple[str, str, str]:
    """What the cache key may hold: a hash of the key (never the key), the user and the region."""
    digest = hashlib.sha256(api_key().encode()).hexdigest()[:16] if api_key() else ""
    return digest, user_id(), tenant()


def client() -> AnalyticsClient:
    """A client for one action (``with client() as c``)."""
    return AnalyticsClient(api_base_url(), api_key() or None, user_id(), tenant() or None)


@st.cache_data(ttl=READ_TTL_S, show_spinner=False)
def _read(base_url: str, ident: tuple[str, str, str], what: str, args: tuple[Any, ...], _key: str) -> Any:
    _, user, region = ident
    with AnalyticsClient(base_url, _key or None, user, region or None) as c:
        return getattr(c, what)(*args)


@st.cache_data(ttl=HISTORY_TTL_S, show_spinner=False)
def _read_history(base_url: str, ident: tuple[str, str, str], limit: int, _key: str) -> list[dict[str, Any]]:
    _, user, region = ident
    with AnalyticsClient(base_url, _key or None, user, region or None) as c:
        return c.history(limit)


def read(what: str, *args: Any) -> Any:
    """A cached call of one read method of ``AnalyticsClient`` (``ready``, ``schema``, ``evaluation``)."""
    if what == "history":
        return _read_history(api_base_url(), identity(), int(args[0]) if args else 50, api_key())
    return _read(api_base_url(), identity(), what, args, api_key())


def read_or_stop(what: str, *args: Any) -> Any:
    """``read``, but on failure show the error and stop the page."""
    try:
        return read(what, *args)
    except ApiError as exc:
        show_error(exc)
        st.stop()


def invalidate() -> None:
    _read.clear()
    _read_history.clear()


def show_error(exc: ApiError) -> None:
    if exc.unreachable:
        st.error(
            f"Analytics API offline: {exc.message}. Start it with `make run` in the project folder "
            "and check API_BASE_URL."
        )
    else:
        st.error(exc.message)


def sidebar() -> None:
    with st.sidebar:
        st.caption(f"Analytics API: `{api_base_url()}`")
        st.text_input(
            "API key",
            key=KEY_STATE,
            type="password",
            help="Needed when the API runs with SQLAGENT_API_KEYS; the key decides which store region you may "
            "see. Sent as X-API-Key and kept in this browser session only.",
        )
        st.text_input(
            "User id",
            key=USER_STATE,
            placeholder=DEFAULT_USER,
            help="Sent as X-User-Id: your query history and feedback are kept under it.",
        )
        st.selectbox(
            "Store region",
            ("", *REGIONS),
            key=TENANT_STATE,
            format_func=lambda r: r or "All regions",
            help="Sent as X-Tenant. Honoured only when the API runs without API keys (development); with keys "
            "the region comes from the key.",
        )
        try:
            ready = read("ready")
        except ApiError as exc:
            st.error("Analytics API offline" if exc.unreachable else exc.message)
        else:
            if ready.get("ready"):
                label = " (stand-in)" if ready.get("is_stand_in") else ""
                st.success(f"API ready: {ready.get('warehouse_backend')} warehouse, {ready.get('generator')}{label}")
            else:
                down = ", ".join(k for k, v in (ready.get("checks") or {}).items() if not v)
                st.warning(f"API up, not ready ({down or 'unknown'})")
        if st.button("Refresh data", width="stretch"):
            invalidate()
            st.rerun()
