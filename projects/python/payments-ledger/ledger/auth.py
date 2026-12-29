# Who is calling, and may they? The token check, the roles and the one table that says who
# may use which route.
#
# Author: Animesh Kumar Dubey

"""With ``OIDC_ISSUER_URI`` set, every route except the probes needs a token of the Keycloak
realm, and ``permissions.json`` (the Java ledger holds the same file) says which roles may
use it. Without it, sign-in is off: everybody is ``LOCAL``, only this computer gets an answer,
and the API refuses a real database.

There is no cookie and no session here, so there is nothing to forge: the gateway holds the
session and sends the token.
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import re
import threading
import time
import urllib.request
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import jwt
from fastapi import Request
from fastapi.routing import APIRoute

from .config import SignIn
from .errors import ProblemError, not_found

logger = logging.getLogger(__name__)

PERMISSIONS_FILE = Path(__file__).resolve().parent.parent / "permissions.json"
MERCHANT = "merchant"
SERVICE_ACCOUNT = "service-account-"
ALGORITHMS = ["RS256", "PS256", "ES256"]
KEYS_KEPT_S = 600.0
# Keycloak is not asked more often than this, neither while it is away nor for tokens with
# invented key names.
KEYCLOAK_REST_S = 10.0
KEYCLOAK_TIMEOUT_S = 3.0


@dataclass(frozen=True)
class Actor:
    """The person or system behind a request."""

    id: str  # Keycloak's own id of the account: it stays the same when a name changes
    name: str  # written down beside a payment step: the user name, or a system's client id
    full_name: str
    roles: frozenset[str]
    merchant_id: str | None = None  # the merchant a merchant's system belongs to

    @property
    def merchant_only(self) -> bool:
        """A merchant's system is held to its own merchant, unless the same account has a
        person's role too."""
        return self.roles == {MERCHANT}

    def may_know(self, merchant_id: str | None) -> bool:
        """Whether this caller may know that something of this merchant exists."""
        return not self.merchant_only or (self.merchant_id is not None and self.merchant_id == merchant_id)


PEOPLE = frozenset({"auditor", "payments-operator", "finance", "admin"})
LOCAL = Actor("local", "local", "Local user", PEOPLE)


# ---- the table ----------------------------------------------------------------------------------
@dataclass(frozen=True)
class Rule:
    open: bool
    roles: frozenset[str]  # empty when any signed-in caller may use the route


def nameless(route: str) -> str:
    """The names of path variables may differ between the table and the code."""
    return re.sub(r"\{[^/]*}", "{}", route)


def parse_permissions(table: dict[str, Any]) -> dict[str, Rule]:
    rules: dict[str, Rule] = {}
    for line in table["routes"]:
        if line.get("only", "python") != "python":
            continue
        allow = line["allow"]
        if isinstance(allow, str):
            if allow not in ("anyone", "signed-in"):
                raise ValueError(f"permissions.json does not say who may use {line['route']}")
            rule = Rule(allow == "anyone", frozenset())
        else:
            unknown = set(allow) - set(table["roles"])
            if unknown or not allow:
                raise ValueError(f"permissions.json names no known role for {line['route']}: {sorted(unknown)}")
            rule = Rule(False, frozenset(allow))
        rules[nameless(line["route"])] = rule
    return rules


def load_permissions() -> dict[str, Rule]:
    return parse_permissions(json.loads(PERMISSIONS_FILE.read_text(encoding="utf-8")))


def require_every_route(routes: Iterable[Any], rules: dict[str, Rule]) -> None:
    """Stops the start when a route has no line in the table, so nobody can add an open one
    by mistake."""
    for route in routes:
        for method in getattr(route, "methods", None) or ():
            # Starlette adds HEAD to its own GET routes (the API docs).
            name = f"{'GET' if method == 'HEAD' else method} {route.path}"
            rule = rules.get(nameless(name))
            if rule is None or not (rule.open or isinstance(route, APIRoute)):
                raise RuntimeError(f"{name} has no line in permissions.json")


# ---- the token ----------------------------------------------------------------------------------
class KeycloakAway(Exception):
    """Keycloak could not be asked and no key is known yet."""


def fetch_keys(url: str) -> dict[str, jwt.PyJWK]:
    with urllib.request.urlopen(url, timeout=KEYCLOAK_TIMEOUT_S) as response:  # noqa: S310 - checked in config
        keys = jwt.PyJWKSet.from_dict(json.load(response))
    return {key.key_id: key for key in keys.keys if key.key_id}


class SigningKeys:
    """Keycloak's public keys. They are read again every ten minutes, and when a token names a
    new one. While Keycloak is away the last keys go on working."""

    def __init__(
        self,
        url: str,
        fetch: Callable[[str], dict[str, jwt.PyJWK]] = fetch_keys,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        self.url = url
        self._fetch = fetch
        self._now = now
        self._lock = threading.Lock()
        self._keys: dict[str, jwt.PyJWK] = {}
        self._read_at = float("-inf")
        self._asked_at = float("-inf")

    def known(self, key_id: str) -> jwt.PyJWK | None:
        """The key, if it needs no question to Keycloak."""
        return self._keys.get(key_id) if self._now() - self._read_at < KEYS_KEPT_S else None

    def get(self, key_id: str) -> jwt.PyJWK | None:
        with self._lock:  # one question at a time; the others then find its answer
            key = self.known(key_id)
            if key is None and self._now() - self._asked_at >= KEYCLOAK_REST_S:
                self._asked_at = self._now()
                try:
                    self._keys = self._fetch(self.url)
                    self._read_at = self._now()
                except (OSError, ValueError, AttributeError, jwt.PyJWTError) as exc:
                    logger.warning("could not read Keycloak's keys: %r", exc)
            if not self._keys:
                raise KeycloakAway
            return key or self._keys.get(key_id)


def actor_from(claims: dict[str, Any]) -> Actor:
    """The person or system in a token that has already been checked."""
    username = claims.get("preferred_username")
    if not isinstance(username, str) or not username.strip() or not claims["sub"]:
        raise jwt.InvalidTokenError("the token does not say who it is for")
    name = username.removeprefix(SERVICE_ACCOUNT)
    # Keycloak has roles of its own in the token too, such as the one that asks for a second step.
    roles = claims.get("roles")
    known = PEOPLE | {MERCHANT}
    return Actor(
        claims["sub"],
        name,
        claims.get("name") or name,
        frozenset(r for r in known if r in roles) if isinstance(roles, list) else frozenset(),
        claims.get("merchant_id"),
    )


Authenticate = Callable[[str | None], Awaitable[Actor]]


def unauthenticated(detail: str) -> ProblemError:
    problem = ProblemError(401, "unauthenticated", detail)
    problem.headers["WWW-Authenticate"] = "Bearer"
    return problem


def token_check(settings: SignIn, keys: SigningKeys | None = None) -> Authenticate:
    """Checks the signature, who issued the token, that it is for this API, and that it has
    not ended."""
    source = keys or SigningKeys(settings.jwks_uri)

    async def check(authorization: str | None) -> Actor:
        scheme, _, token = (authorization or "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise unauthenticated("sign in first")
        try:
            key_id = jwt.get_unverified_header(token).get("kid") or ""
            key = source.known(key_id) or await asyncio.to_thread(source.get, key_id)
            if key is None:
                raise jwt.InvalidTokenError("no key for this token")
            claims = jwt.decode(
                token,
                key,
                algorithms=ALGORITHMS,
                audience=settings.audience,
                issuer=settings.issuer,
                leeway=5,
                options={"require": ["exp", "sub", "aud", "iss"]},
            )
            return actor_from(claims)
        except KeycloakAway:
            problem = ProblemError(
                503, "sign_in_unavailable", "sign-in is not available right now; try again shortly", retry_after_s=10
            )
            problem.headers["Retry-After"] = "10"
            raise problem from None
        except jwt.PyJWTError:
            raise unauthenticated("the sign-in has ended or is not valid; sign in again") from None

    return check


# ---- in front of every route --------------------------------------------------------------------
def from_this_computer(host: str | None) -> bool:
    try:
        return ipaddress.ip_address(host or "").is_loopback
    except ValueError:
        return True  # no network in between: a test client or a local socket


def guard(authenticate: Authenticate | None, rules: dict[str, Rule]) -> Callable[[Request], Awaitable[None]]:
    """The dependency of the whole app. It runs before a route reads the body, so a stranger's
    request costs nothing. Without ``authenticate``, sign-in is off."""

    async def check(request: Request) -> None:
        rule = rules[nameless(f"{request.method} {request.scope['route'].path}")]
        if rule.open:
            return
        if authenticate is None:
            if not from_this_computer(request.client.host if request.client else None):
                raise ProblemError(403, "forbidden", "without sign-in this API answers to its own computer only")
            request.state.actor = LOCAL
            return
        actor = await authenticate(request.headers.get("Authorization"))
        request.state.actor = actor
        if rule.roles and not rule.roles & actor.roles:
            raise ProblemError(403, "forbidden", f"this needs one of these roles: {', '.join(sorted(rule.roles))}")

    return check


def own_merchant(actor: Actor, merchant_id: str) -> None:
    """For a merchant's own system, another merchant does not exist."""
    if not actor.may_know(merchant_id):
        raise not_found("merchant", merchant_id)
