# Author: Animesh Kumar Dubey

"""Settings, cached reads and the sidebar shared by every page.

The API token (only needed when the API sets EVALH_API_TOKEN) lives in this browser session's
``st.session_state``: it is never written to disk, logged or baked into the image. Reads are cached for a few
seconds per (API, token, call) so moving between pages does not re-query the run history every time.
"""

from __future__ import annotations

import os
from typing import Any

import streamlit as st

from .client import ApiError, EvalClient

DEFAULT_API_BASE_URL = "http://localhost:8000"
TOKEN_KEY = "api_token"
READ_TTL_S = 10


def api_base_url() -> str:
    return os.environ.get("API_BASE_URL", DEFAULT_API_BASE_URL).rstrip("/")


def api_token() -> str:
    return str(st.session_state.get(TOKEN_KEY, "") or "")


@st.cache_data(ttl=READ_TTL_S, show_spinner=False)
def _read(base_url: str, token: str, what: str, args: tuple[Any, ...]) -> Any:
    with EvalClient(base_url, token or None) as c:
        return getattr(c, what)(*args)


def read(what: str, *args: Any) -> Any:
    """A cached call of one ``EvalClient`` method (``runs``, ``run``, ``trend``...)."""
    return _read(api_base_url(), api_token(), what, args)


def read_or_stop(what: str, *args: Any) -> Any:
    """``read``, but on failure show the error and stop the page."""
    try:
        return read(what, *args)
    except ApiError as exc:
        show_error(exc)
        st.stop()


def invalidate() -> None:
    _read.clear()


def show_error(exc: ApiError) -> None:
    if exc.unreachable:
        st.error(
            f"Eval API offline: {exc.message}. Start it with `make serve` (or `python -m evalh serve`) "
            "and check API_BASE_URL."
        )
    else:
        st.error(exc.message)


def sidebar() -> None:
    with st.sidebar:
        st.caption(f"Eval API: `{api_base_url()}`")
        st.text_input(
            "API token (optional)",
            key=TOKEN_KEY,
            type="password",
            help="Only needed when the API sets EVALH_API_TOKEN. Sent as X-API-Token and kept in this "
            "browser session only.",
        )
        try:
            health = read("health")
        except ApiError as exc:
            st.error("Eval API offline" if exc.unreachable else exc.message)
        else:
            if health.get("status") == "ok":
                st.success(f"API up: {health.get('runs', 0)} runs ({health.get('source')})")
            else:
                st.warning(f"API up, run history unavailable ({health.get('source')})")
        if st.button("Refresh data", width="stretch"):
            invalidate()
            st.rerun()
