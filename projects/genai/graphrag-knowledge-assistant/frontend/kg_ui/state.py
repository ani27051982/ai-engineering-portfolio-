# Author: Animesh Kumar Dubey

"""Settings, cached reads and the sidebar shared by every page.

The API key (needed only to add documents or re-index) lives in this browser session's
``st.session_state``: it is never written to disk, logged or baked into the image. Reads are cached
for a few seconds per (API, call, arguments) so moving between pages does not re-read the graph.
Questions are never cached here; the API has its own answer cache and reports hits in X-Cache.
"""

from __future__ import annotations

import os
from typing import Any

import streamlit as st

from .client import ApiError, KnowledgeClient
from .views import plain

DEFAULT_API_BASE_URL = "http://localhost:8000"
KEY_STATE = "api_key"
READ_TTL_S = 15


def api_base_url() -> str:
    return os.environ.get("API_BASE_URL", DEFAULT_API_BASE_URL).rstrip("/")


def api_key() -> str:
    return str(st.session_state.get(KEY_STATE, "") or "")


def client() -> KnowledgeClient:
    """A client for one request or form submission; close it (``with client() as c``)."""
    return KnowledgeClient(api_base_url(), api_key() or None)


@st.cache_data(ttl=READ_TTL_S, show_spinner=False)
def _read(base_url: str, what: str, args: tuple[Any, ...]) -> Any:
    # reads need no key, so the key is not part of the cache key and never reaches the cache
    with KnowledgeClient(base_url) as c:
        return getattr(c, what)(*args)


def read(what: str, *args: Any) -> Any:
    """A cached call of one read method of ``KnowledgeClient`` (``entities``, ``community``...)."""
    return _read(api_base_url(), what, args)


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
    if exc.timed_out:
        st.warning(
            f"{exc.message[0].upper()}{exc.message[1:]}. The API is running and may still be working on the "
            "request: look at the Documents page before you send it again."
        )
    elif exc.unreachable:
        st.error(
            f"Knowledge API offline: {exc.message}. Start it with `make run` in the project folder "
            "and check API_BASE_URL."
        )
    else:
        st.error(plain(exc.message))


def sidebar() -> None:
    with st.sidebar:
        st.caption(f"Knowledge API: `{api_base_url()}`")
        st.text_input(
            "API key",
            key=KEY_STATE,
            type="password",
            help="Only needed to add documents or re-index (one of the API's KG_API_KEYS). Sent as "
            "X-API-Key and kept in this browser session only.",
        )
        try:
            ready = read("ready")
        except ApiError as exc:
            st.error("Knowledge API offline" if exc.unreachable else plain(exc.message))
        else:
            if ready.get("ready"):
                st.success(f"API ready: {ready.get('store')} store, graph revision {ready.get('graph_revision')}")
            else:
                st.warning(f"API up, store not ready ({ready.get('store')})")
        if st.button("Refresh data", width="stretch"):
            invalidate()
            st.rerun()
