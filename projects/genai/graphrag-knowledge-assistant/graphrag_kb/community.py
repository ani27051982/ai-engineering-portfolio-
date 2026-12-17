# Author: Animesh Kumar Dubey

"""Hierarchical community detection: Louvain modularity optimisation, written out.

Each pass has two phases. Local moving visits the nodes in a seeded random order and
moves each one to the neighbouring community with the largest modularity gain

    gain(i -> C) = k_i,in(C) - resolution * tot(C) * k_i / (2m)

until a full sweep moves nothing. Aggregation then turns every community into one node
(internal edges become a self-loop), and the next pass runs on that smaller graph. Every
pass that changes something yields one level of the hierarchy: level 0 is the finest
partition, the last level the coarsest.

Plain Louvain can leave a community internally disconnected; Leiden's refinement step
exists to prevent that. Here each community is split into its connected components after
local moving, which gives the same guarantee (every community is connected) without the
rest of Leiden. With the same graph and seed the result is identical on every run.
"""

from __future__ import annotations

import hashlib
import random
from collections import defaultdict
from dataclasses import dataclass

from .models import Community, Relation

Adjacency = dict[str, dict[str, float]]


@dataclass(frozen=True)
class Hierarchy:
    levels: list[dict[str, str]]  # per level: original node -> community label
    modularity: list[float]


def build_adjacency(nodes: list[str], relations: list[Relation]) -> Adjacency:
    adj: Adjacency = {n: {} for n in sorted(nodes)}
    for rel in relations:
        u, v = rel.source_id, rel.target_id
        if u not in adj or v not in adj or u == v:
            continue
        w = rel.weight / 10.0
        adj[u][v] = adj[u].get(v, 0.0) + w
        adj[v][u] = adj[v].get(u, 0.0) + w
    return adj


def _degrees(adj: Adjacency) -> dict[str, float]:
    return {n: sum(w for v, w in nbrs.items() if v != n) + 2 * nbrs.get(n, 0.0) for n, nbrs in adj.items()}


def modularity(adj: Adjacency, partition: dict[str, str], resolution: float = 1.0) -> float:
    k = _degrees(adj)
    m2 = sum(k.values())
    if m2 == 0:
        return 0.0
    internal: dict[str, float] = defaultdict(float)
    total: dict[str, float] = defaultdict(float)
    for n, nbrs in adj.items():
        total[partition[n]] += k[n]
        for v, w in nbrs.items():
            if partition[v] == partition[n]:
                internal[partition[n]] += w if v != n else 2 * w
    return sum(internal[c] / m2 - resolution * (total[c] / m2) ** 2 for c in total)


def _local_moving(adj: Adjacency, resolution: float, rng: random.Random) -> dict[str, str]:
    k = _degrees(adj)
    m2 = sum(k.values())
    comm = {n: n for n in adj}
    if m2 == 0:
        return comm
    tot = dict(k)
    order = sorted(adj)
    rng.shuffle(order)
    moved = True
    while moved:
        moved = False
        for n in order:
            old = comm[n]
            weights: dict[str, float] = defaultdict(float)
            for v, w in adj[n].items():
                if v != n:
                    weights[comm[v]] += w
            tot[old] -= k[n]
            best, best_gain = old, weights.get(old, 0.0) - resolution * tot[old] * k[n] / m2
            for c in sorted(weights):
                gain = weights[c] - resolution * tot[c] * k[n] / m2
                if gain > best_gain + 1e-12:
                    best, best_gain = c, gain
            tot[best] += k[n]
            comm[n] = best
            if best != old:
                moved = True
    return comm


def _split_disconnected(adj: Adjacency, comm: dict[str, str]) -> dict[str, str]:
    members: dict[str, list[str]] = defaultdict(list)
    for n in sorted(comm):
        members[comm[n]].append(n)
    result: dict[str, str] = {}
    for label, nodes in members.items():
        inside = set(nodes)
        seen: set[str] = set()
        part = 0
        for start in nodes:
            if start in seen:
                continue
            stack = [start]
            seen.add(start)
            while stack:
                node = stack.pop()
                result[node] = f"{label}~{part}"
                for v in adj[node]:
                    if v in inside and v not in seen:
                        seen.add(v)
                        stack.append(v)
            part += 1
    return result


def _aggregate(adj: Adjacency, comm: dict[str, str]) -> Adjacency:
    new: Adjacency = {c: {} for c in sorted(set(comm.values()))}
    for u, nbrs in adj.items():
        for v, w in nbrs.items():
            if u > v:
                continue  # each undirected edge once (self-loops have u == v)
            cu, cv = comm[u], comm[v]
            if cu == cv:
                new[cu][cu] = new[cu].get(cu, 0.0) + w
            else:
                new[cu][cv] = new[cu].get(cv, 0.0) + w
                new[cv][cu] = new[cv].get(cu, 0.0) + w
    return new


def louvain(adj: Adjacency, resolution: float = 1.0, seed: int = 42, max_levels: int = 10) -> Hierarchy:
    rng = random.Random(seed)
    original = sorted(adj)
    mapping = {n: n for n in original}  # original node -> node of the current graph
    graph = adj
    levels: list[dict[str, str]] = []
    scores: list[float] = []
    for _ in range(max_levels):
        comm = _split_disconnected(graph, _local_moving(graph, resolution, rng))
        if len(set(comm.values())) == len(graph):
            break  # nothing merged: the hierarchy is complete
        mapping = {n: comm[mapping[n]] for n in original}
        levels.append(dict(mapping))
        scores.append(modularity(adj, mapping, resolution))
        graph = _aggregate(graph, comm)
    if not levels:
        levels.append({n: n for n in original})
        scores.append(modularity(adj, levels[0], resolution))
    return Hierarchy(levels=levels, modularity=scores)


def detect_communities(
    entity_ids: list[str], relations: list[Relation], resolution: float = 1.0, seed: int = 42
) -> tuple[list[Community], Hierarchy]:
    """Communities for every level, with stable ids ("L0-C3") and parent links."""
    adj = build_adjacency(entity_ids, relations)
    hierarchy = louvain(adj, resolution=resolution, seed=seed)
    communities: list[Community] = []
    label_to_id: list[dict[str, str]] = []
    for level, partition in enumerate(hierarchy.levels):
        groups: dict[str, list[str]] = defaultdict(list)
        for node, label in partition.items():
            groups[label].append(node)
        ordered = sorted(groups.values(), key=lambda members: (-len(members), min(members)))
        ids: dict[str, str] = {}
        for index, members in enumerate(ordered):
            cid = f"L{level}-C{index}"
            ids[partition[members[0]]] = cid
            members.sort()
            digest = hashlib.sha1("|".join(members).encode()).hexdigest()[:16]
            communities.append(Community(cid, level, None, members, digest))
        label_to_id.append(ids)
    by_id = {c.community_id: c for c in communities}
    for level in range(len(hierarchy.levels) - 1):
        upper = hierarchy.levels[level + 1]
        for cid in label_to_id[level].values():
            member = by_id[cid].entity_ids[0]
            by_id[cid].parent_id = label_to_id[level + 1][upper[member]]
    return communities, hierarchy
