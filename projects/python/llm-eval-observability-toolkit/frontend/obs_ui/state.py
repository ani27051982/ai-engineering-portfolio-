# Settings, cached reads and the sidebar shared by every page. Reads are cached for a few seconds
# per (API, call, arguments) so moving between pages does not query the API every time.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import os
from typing import Any

import streamlit as st

from .client import ApiError, ObsClient

DEFAULT_API_BASE_URL = "http://localhost:8000"
READ_TTL_S = 10


def api_base_url() -> str:
    return os.environ.get("API_BASE_URL", DEFAULT_API_BASE_URL).rstrip("/")


@st.cache_data(ttl=READ_TTL_S, show_spinner=False)
def _read(base_url: str, what: str, args: tuple[Any, ...], kwargs: tuple[tuple[str, Any], ...]) -> Any:
    with ObsClient(base_url) as c:
        return getattr(c, what)(*args, **dict(kwargs))


def read(what: str, *args: Any, **kwargs: Any) -> Any:
    """A cached call of one ObsClient method (summary, traces, trace, alerts, runs...)."""
    return _read(api_base_url(), what, args, tuple(sorted(kwargs.items())))


def read_or_stop(what: str, *args: Any, **kwargs: Any) -> Any:
    try:
        return read(what, *args, **kwargs)
    except ApiError as exc:
        show_error(exc)
        st.stop()


def show_error(exc: ApiError) -> None:
    if exc.unreachable:
        st.error(f"llmobs API offline: {exc.message}. Start it with `make serve-demo` or set API_BASE_URL.")
    else:
        st.error(exc.message)


def sidebar() -> None:
    with st.sidebar:
        st.caption(f"API: {api_base_url()}")
        try:
            ready = read("ready")
        except ApiError:
            st.error("llmobs API offline")
            return
        if ready.get("http_status") == 200:
            st.success(f"API ready: store {ready.get('store')}, Kafka {ready.get('kafka')}")
        else:
            st.warning(f"API up, not ready: {ready.get('checks')}")
        st.caption(f"Judge: {ready.get('judge')} (stand-in means not a model)")
        if st.button("Refresh data"):
            st.cache_data.clear()
