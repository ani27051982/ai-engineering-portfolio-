# Author: Animesh Kumar Dubey

"""Traffic routing between the production model and an optional candidate."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from enum import Enum


class Mode(str, Enum):
    OFF = "off"
    SHADOW = "shadow"
    CANARY = "canary"


class Route(str, Enum):
    PRODUCTION = "production"  # served by production, nothing else scored
    SHADOW = "shadow"  # served by production, candidate scored a copy off the response path
    CANARY = "canary"  # served by the candidate


@dataclass
class RouterState:
    production_version: str | None
    candidate_version: str | None = None
    mode: Mode = Mode.OFF
    canary_percent: float = 0.0
    # Comparison window: prediction records are tagged with it and the report reads only
    # the current window. A new id starts when the candidate changes, on reset, promote
    # and rollback. Not part of to_dict, which is the public router shape.
    window_id: str = ""

    def to_dict(self) -> dict:
        return {
            "production_version": self.production_version,
            "candidate_version": self.candidate_version,
            "mode": self.mode.value,
            "canary_percent": self.canary_percent,
        }


@dataclass(frozen=True)
class RouteDecision:
    serve_version: str
    route: Route
    mirror_version: str | None = None  # version to score in the background, if any


BUCKETS = 10_000


def bucket_for(routing_key: str) -> float:
    """Map a routing key to a stable bucket in [0, 100) with 0.01 resolution."""
    digest = hashlib.sha256(routing_key.encode("utf-8")).digest()
    return (int.from_bytes(digest[:8], "big") % BUCKETS) / (BUCKETS / 100)


def choose_route(
    state: RouterState, routing_key: str, canary_mirror: bool = True
) -> RouteDecision:
    """Decide which version serves a request and which (if any) scores a copy.

    * off: production only.
    * shadow: production serves; the candidate scores a copy whose result is logged only.
    * canary: a stable hash of the routing key sends ``canary_percent`` of keys to the
      candidate. With ``canary_mirror`` the version that did not serve also scores a copy
      so the comparison report stays paired.
    """
    if state.production_version is None:
        raise ValueError("no production version configured")
    prod, cand = state.production_version, state.candidate_version

    if cand is None or state.mode is Mode.OFF:
        return RouteDecision(prod, Route.PRODUCTION)
    if state.mode is Mode.SHADOW:
        return RouteDecision(prod, Route.SHADOW, mirror_version=cand)
    # canary
    if bucket_for(routing_key) < state.canary_percent:
        return RouteDecision(cand, Route.CANARY, mirror_version=prod if canary_mirror else None)
    return RouteDecision(prod, Route.PRODUCTION, mirror_version=cand if canary_mirror else None)
