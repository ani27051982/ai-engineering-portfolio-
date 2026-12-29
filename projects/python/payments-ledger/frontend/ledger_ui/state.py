# Session helpers shared by every page: who is signed in, the API base URL, cached reads,
# error display and the sidebar with the API's readiness.
#
# Author: Animesh Kumar Dubey

"""This server asks the API on behalf of the person in front of the page: it passes on the
cookies that the sign-in gateway gave their browser. Reads are cached for a few seconds per
(API, person, call), so switching pages does not hammer the API and nobody is ever shown what
was read for somebody else. An upload clears the cache so the next read shows the settled
payments."""

from __future__ import annotations

import os
from typing import Any
from urllib.parse import quote, urlsplit

import streamlit as st

from .client import FORGERY_COOKIE, ApiError, LedgerClient

DEFAULT_API_BASE_URL = "http://localhost:8000"
READ_TTL_S = 5
# The gateway's cookies: the first name is for https, the second for your own computer.
PERSON_COOKIES = ("__Host-session", "session", FORGERY_COOKIE)


def api_base_url() -> str:
    return os.environ.get("API_BASE_URL", DEFAULT_API_BASE_URL).rstrip("/")


def cookies() -> dict[str, str]:
    return dict(st.context.cookies)


def person() -> dict[str, str]:
    held = cookies()
    return {name: held[name] for name in PERSON_COOKIES if name in held}


def client() -> LedgerClient:
    return LedgerClient(api_base_url(), person=person())


@st.cache_data(ttl=READ_TTL_S, show_spinner=False)
def _read(base_url: str, who: dict[str, str], what: str, args: tuple[Any, ...]) -> Any:
    # Streamlit builds the key of the cache from all four, so each person has reads of their own.
    with LedgerClient(base_url, person=who) as c:
        return getattr(c, what)(*args)


def read(what: str, *args: Any) -> Any:
    """Cached call of a LedgerClient read method (``payments``, ``payment``, ...)."""
    return _read(api_base_url(), person(), what, args)


def invalidate() -> None:
    _read.clear()


def roles() -> set[str]:
    """What the page may offer. What somebody may really do is decided by the API, every time."""
    return set(read("me")["roles"])


def link(text: str, address: str) -> None:
    """A link to the gateway. Streamlit's own links open a new tab."""
    st.markdown(f'<a href="{address}" target="_self">{text}</a>', unsafe_allow_html=True)


def show_sign_in() -> None:
    st.warning("You are signed out, or your sign-in has ended.")
    page = urlsplit(st.context.url or "").path or "/"
    link("Sign in", f"/auth/sign-in?returnTo={quote(page, safe='')}")


def gate() -> None:
    """Runs before every page. Nobody signed in, or no role yet: the page stops here."""
    try:
        me = read("me")
    except ApiError as exc:
        if exc.signed_out:
            show_sign_in()
            st.stop()
        return  # the page itself says what is wrong with the API
    with st.sidebar:
        if not me["sign_in"]:
            st.info("Sign-in is off. This page is for your own computer only.")
            return
        st.markdown(f"**{me['full_name'].replace('*', '')}**")
        st.caption(", ".join(me["roles"]) or "no role yet")
        link("Sign out", "/auth/sign-out")
    if not me["roles"]:
        st.title(f"Welcome, {me['full_name']}")
        st.info("Your account has no role in this project yet. Ask an administrator for one, then sign in again.")
        st.stop()


def show_error(exc: ApiError) -> None:
    if exc.signed_out:
        show_sign_in()
    elif exc.unreachable:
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
