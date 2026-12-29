# Session helpers: one API client per session (base URL from API_BASE_URL, API key from the
# sidebar), the sidebar status line, and a read wrapper that shows an error and stops the page.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import os

import streamlit as st

from .client import ApiError, RagClient


def client() -> RagClient:
    base = os.getenv("API_BASE_URL", "http://localhost:8000")
    # the API's own setting may list several keys (one per client); a request carries one
    from_env = next((k.strip() for k in os.getenv("REGRAG_API_KEY", "").split(",") if k.strip()), None)
    return RagClient(base, st.session_state.get("api_key") or from_env)


def sidebar() -> None:
    with st.sidebar:
        try:
            h = client().health()
            st.success(f"API up: {h['documents']} document versions, {h['chunks']} chunks")
            st.caption(f"store {h['store']}, search {h['search_backend']}, generator {h['generator']}")
        except ApiError as exc:
            st.error("API offline" if exc.unreachable else f"API error: {exc.message}")
        st.text_input("API key (for the audit log and evaluation runs)", key="api_key", type="password")
        st.caption("Synthetic policies of a fictional firm. Answers quote policy text; they are not advice.")


def stop_with(exc: ApiError) -> None:
    st.error("API offline: start it with `make run`." if exc.unreachable else f"Request failed: {exc.message}")
    st.stop()


def read_or_stop(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except ApiError as exc:
        stop_with(exc)
