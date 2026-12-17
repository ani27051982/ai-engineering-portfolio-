# Author: Animesh Kumar Dubey

"""Session settings, cached reads and the sidebar shared by every page.

The admin token lives only in this browser session's ``st.session_state``; it is never
written to disk, logged or baked into the image. Reads are cached for a few seconds per
(gateway, token) so switching pages does not hammer the gateway; every write clears them.
"""

from __future__ import annotations

import os
from typing import Any

import streamlit as st

from .client import ApiError, GatewayClient

DEFAULT_API_BASE_URL = "http://localhost:8000"
TOKEN_KEY = "admin_token"
FLASH_KEY = "flash"
READ_TTL_S = 5


def api_base_url() -> str:
    return os.environ.get("API_BASE_URL", DEFAULT_API_BASE_URL).rstrip("/")


def admin_token() -> str:
    return str(st.session_state.get(TOKEN_KEY, "") or "")


def client() -> GatewayClient:
    return GatewayClient(api_base_url(), admin_token() or None)


@st.cache_data(ttl=READ_TTL_S, show_spinner=False)
def _read(base_url: str, token: str, what: str) -> Any:
    with GatewayClient(base_url, token or None) as c:
        return getattr(c, what)()


def read(what: str) -> Any:
    """``health``, ``router``, ``compare``, ``models`` or ``metrics_text``, cached briefly."""
    return _read(api_base_url(), admin_token(), what)


def invalidate() -> None:
    _read.clear()


def flash(kind: str, message: str) -> None:
    """Show a message after the next rerun (used after a write)."""
    st.session_state[FLASH_KEY] = (kind, message)


def show_flash() -> None:
    item = st.session_state.pop(FLASH_KEY, None)
    if item:
        kind, message = item
        getattr(st, kind)(message)


def require_token() -> bool:
    """Stop the page with a hint when no admin token was entered."""
    if admin_token():
        return True
    st.info(
        "Enter the gateway's admin token in the sidebar to see this page. It is kept in "
        "this browser session only."
    )
    st.stop()
    return False  # pragma: no cover - st.stop() raises


def show_error(exc: ApiError) -> None:
    if exc.unreachable:
        st.error(f"Gateway offline: {exc.message}. Start it with `make run` or check API_BASE_URL.")
    else:
        st.error(exc.message)


def sidebar() -> None:
    with st.sidebar:
        st.caption(f"Gateway: `{api_base_url()}`")
        st.text_input(
            "Admin token",
            key=TOKEN_KEY,
            type="password",
            help="Sent as X-Admin-Token. Kept in this browser session only.",
        )
        try:
            health = read("health")
        except ApiError as exc:
            st.error("Gateway offline" if exc.unreachable else exc.message)
        else:
            if health.get("status") == "ok":
                st.success(f"Gateway up, production {health.get('production_version')}")
            else:
                st.warning("Gateway up, no production model registered")
        if st.button("Refresh data", width="stretch"):
            invalidate()
            st.rerun()
