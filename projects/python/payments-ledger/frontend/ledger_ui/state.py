# Session helpers shared by every page: the API base URL, cached reads, error display and
# the sidebar with the API's readiness.
#
# Author: Animesh Kumar Dubey

"""Reads are cached for a few seconds per (API, call) so switching pages does not hammer
the API; an upload clears the cache so the next read shows the settled payments."""

from __future__ import annotations

import os
from typing import Any

import streamlit as st

from .client import ApiError, LedgerClient

DEFAULT_API_BASE_URL = "http://localhost:8000"
READ_TTL_S = 5


def api_base_url() -> str:
    return os.environ.get("API_BASE_URL", DEFAULT_API_BASE_URL).rstrip("/")


def client() -> LedgerClient:
    return LedgerClient(api_base_url())


@st.cache_data(ttl=READ_TTL_S, show_spinner=False)
def _read(base_url: str, what: str, args: tuple[Any, ...]) -> Any:
    with LedgerClient(base_url) as c:
        return getattr(c, what)(*args)


def read(what: str, *args: Any) -> Any:
    """Cached call of a LedgerClient read method (``payments``, ``payment``, ...)."""
    return _read(api_base_url(), what, args)


def invalidate() -> None:
    _read.clear()


def show_error(exc: ApiError) -> None:
    if exc.unreachable:
        st.error(f"Ledger API offline: {exc.message}. Start it with `make run` or check API_BASE_URL.")
    elif exc.code == "still_running":
        st.warning(exc.message)
    else:
        st.error(exc.message)


def sidebar() -> None:
    with st.sidebar:
        st.caption(f"API: `{api_base_url()}`")
        try:
            ready = read("ready")
        except ApiError as exc:
            st.error(f"Ledger API offline: {exc.message}")
            return
        if ready.get("ready"):
            st.success(f"Ledger API ready, store {ready['checks'].get('store', '?')}")
        else:
            st.warning("Ledger API is up but not ready")
        st.caption("All amounts are integers in minor units, shown with 2 decimals.")
