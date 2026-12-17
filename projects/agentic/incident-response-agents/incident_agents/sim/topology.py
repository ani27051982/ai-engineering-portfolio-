# Author: Animesh Kumar Dubey

"""The simulated estate: Corvid Market, a fictional online grocer.

Ten deployable services and the data stores, caches and external providers they depend on. Edges
point from a caller to what it calls ("checkout -> payments"). Only services can be targeted by
actions that change pods (restart, scale, rollback); data stores never can (the policy deny list),
caches can be flushed and external providers can be failed over to their secondary.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Node:
    name: str
    kind: str  # service | datastore | cache | external
    tier: int = 2  # 1 is customer critical
    team: str = "platform"
    replicas: int = 0
    version: str = ""
    depends_on: tuple[str, ...] = ()
    secondary: str | None = None  # externals: the failover target
    flags: tuple[str, ...] = ()
    description: str = ""
    metrics: tuple[str, ...] = field(default_factory=tuple)


SERVICE_METRICS = (
    "request_rate",
    "latency_p99_ms",
    "error_rate",
    "cpu_utilization",
    "cpu_throttling",
    "memory_utilization",
)
DATASTORE_METRICS = ("cpu_utilization", "connections_utilization", "latency_p99_ms")
CACHE_METRICS = ("hit_ratio", "memory_utilization", "evictions_per_s")
EXTERNAL_METRICS = ("success_rate", "latency_p99_ms")


def _svc(name, tier, team, replicas, version, deps, flags=(), description="", extra=()):
    return Node(
        name=name,
        kind="service",
        tier=tier,
        team=team,
        replicas=replicas,
        version=version,
        depends_on=tuple(deps),
        flags=tuple(flags),
        description=description,
        metrics=SERVICE_METRICS + tuple(extra),
    )


NODES: dict[str, Node] = {
    n.name: n
    for n in [
        _svc(
            "web-frontend",
            2,
            "storefront",
            4,
            "5.12.3",
            ["api-gateway"],
            description="Server side rendered storefront",
        ),
        _svc(
            "api-gateway",
            1,
            "platform",
            6,
            "3.8.1",
            ["checkout", "catalog", "search", "accounts", "recommendations"],
            description="Public API entry point; routes, authenticates and rate limits",
        ),
        _svc(
            "checkout",
            1,
            "orders",
            6,
            "2.30.4",
            ["payments", "inventory", "orders-db", "notifications"],
            flags=["checkout.one-click-v2"],
            extra=("db_pool_utilization",),
            description="Basket to order: reserves stock, takes payment, writes the order",
        ),
        _svc(
            "payments",
            1,
            "payments",
            4,
            "4.2.0",
            ["payment-provider"],
            description="Payment authorisation and capture through the card provider",
        ),
        _svc(
            "inventory",
            2,
            "orders",
            4,
            "1.19.2",
            ["inventory-db"],
            extra=("db_pool_utilization",),
            description="Stock levels and reservations",
        ),
        _svc(
            "catalog",
            2,
            "storefront",
            5,
            "6.4.0",
            ["catalog-db", "product-cache"],
            flags=["catalog.new-pricing-engine", "catalog.request-coalescing"],
            extra=("db_pool_utilization", "cache_hit_ratio"),
            description="Products, prices and availability for the storefront",
        ),
        _svc(
            "search",
            2,
            "discovery",
            4,
            "2.7.5",
            ["catalog", "search-index"],
            flags=["search.semantic-ranking"],
            description="Product search",
        ),
        _svc(
            "accounts",
            1,
            "identity",
            4,
            "3.3.2",
            ["accounts-db", "session-cache"],
            flags=["accounts.session-request-coalescing"],
            extra=("db_pool_utilization", "cache_hit_ratio"),
            description="Sign in, sessions and customer profiles",
        ),
        _svc(
            "recommendations",
            3,
            "discovery",
            3,
            "0.14.1",
            ["catalog", "product-cache"],
            flags=["recommendations.realtime-model"],
            extra=("cache_hit_ratio",),
            description="Product recommendations on the home and basket pages",
        ),
        _svc(
            "notifications",
            3,
            "orders",
            2,
            "1.6.0",
            ["email-provider"],
            description="Order confirmation e-mails and texts",
        ),
        Node(
            "orders-db",
            "datastore",
            1,
            "orders",
            metrics=DATASTORE_METRICS,
            description="PostgreSQL, orders",
        ),
        Node(
            "inventory-db",
            "datastore",
            2,
            "orders",
            metrics=DATASTORE_METRICS,
            description="PostgreSQL, stock",
        ),
        Node(
            "catalog-db",
            "datastore",
            2,
            "storefront",
            metrics=DATASTORE_METRICS,
            description="PostgreSQL, products and prices",
        ),
        Node(
            "accounts-db",
            "datastore",
            1,
            "identity",
            metrics=DATASTORE_METRICS,
            description="PostgreSQL, customers",
        ),
        Node(
            "product-cache",
            "cache",
            2,
            "storefront",
            metrics=CACHE_METRICS,
            description="Redis, product and price cache",
        ),
        Node(
            "session-cache",
            "cache",
            1,
            "identity",
            metrics=CACHE_METRICS,
            description="Redis, sessions",
        ),
        Node(
            "search-index",
            "datastore",
            2,
            "discovery",
            metrics=DATASTORE_METRICS,
            description="Search index cluster",
        ),
        Node(
            "payment-provider",
            "external",
            1,
            "payments",
            secondary="payment-provider-b",
            metrics=EXTERNAL_METRICS,
            description="Card payment provider (primary region)",
        ),
        Node(
            "email-provider",
            "external",
            3,
            "orders",
            secondary="email-provider-b",
            metrics=EXTERNAL_METRICS,
            description="Transactional e-mail provider (primary)",
        ),
    ]
}

SERVICES = tuple(n for n, node in NODES.items() if node.kind == "service")
ALL_FLAGS = tuple(f for node in NODES.values() for f in node.flags)


def node(name: str) -> Node:
    try:
        return NODES[name]
    except KeyError:
        raise KeyError(f"unknown service or dependency {name!r}") from None


def callers_of(name: str) -> list[str]:
    """Direct upstream callers: the nodes whose depends_on contains name."""
    return sorted(n for n, nd in NODES.items() if name in nd.depends_on)


def downstream(name: str, depth: int = 1) -> list[tuple[str, int]]:
    """What name depends on, breadth first, with the distance."""
    seen = {name}
    out: list[tuple[str, int]] = []
    queue = deque([(name, 0)])
    while queue:
        current, d = queue.popleft()
        if d >= depth:
            continue
        for dep in NODES[current].depends_on:
            if dep not in seen:
                seen.add(dep)
                out.append((dep, d + 1))
                queue.append((dep, d + 1))
    return out


def upstream_closure(name: str) -> set[str]:
    """Everything that calls name directly or transitively (who is hurt when name breaks)."""
    seen: set[str] = set()
    queue = deque([name])
    while queue:
        current = queue.popleft()
        for caller in callers_of(current):
            if caller not in seen:
                seen.add(caller)
                queue.append(caller)
    return seen


def blast_radius(name: str) -> int:
    """The node itself plus every transitive caller."""
    return 1 + len(upstream_closure(name))


def flag_owner(flag: str) -> str | None:
    for n, nd in NODES.items():
        if flag in nd.flags:
            return n
    return None
