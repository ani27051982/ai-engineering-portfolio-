# Author: Animesh Kumar Dubey

"""Export the graph for visualisation: GraphML (Gephi, yEd, Cytoscape) or JSON
(nodes and links, the shape d3-force and most JavaScript graph libraries read)."""

from __future__ import annotations

import json
from xml.sax.saxutils import escape, quoteattr

from .store.base import GraphStore
from .text import storable


def _community_of(store: GraphStore, level: int) -> dict[str, str]:
    return {eid: c.community_id for c in store.communities(level) for eid in c.entity_ids}


def export_json(store: GraphStore, level: int = 0) -> str:
    community = _community_of(store, level)
    nodes = [
        {
            "id": e.entity_id,
            "name": e.name,
            "type": e.type,
            "degree": e.degree,
            "community": community.get(e.entity_id),
            "description": e.description,
        }
        for e in store.entities()
    ]
    links = [
        {
            "id": r.relation_id,
            "source": r.source_id,
            "target": r.target_id,
            "type": r.type,
            "weight": r.weight,
            "chunks": r.chunk_ids,
        }
        for r in store.relations()
    ]
    communities = [
        {"id": r.community_id, "level": r.level, "title": r.title, "rating": r.rating} for r in store.reports()
    ]
    return (
        json.dumps(
            {"nodes": nodes, "links": links, "communities": communities, "graph_revision": store.graph_revision()},
            indent=2,
        )
        + "\n"
    )


def export_graphml(store: GraphStore, level: int = 0) -> str:
    community = _community_of(store, level)
    out = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<graphml xmlns="http://graphml.graphdrawing.org/xmlns">',
        '  <key id="name" for="node" attr.name="name" attr.type="string"/>',
        '  <key id="type" for="node" attr.name="type" attr.type="string"/>',
        '  <key id="community" for="node" attr.name="community" attr.type="string"/>',
        '  <key id="degree" for="node" attr.name="degree" attr.type="int"/>',
        '  <key id="rel" for="edge" attr.name="type" attr.type="string"/>',
        '  <key id="weight" for="edge" attr.name="weight" attr.type="double"/>',
        '  <graph id="knowledge-graph" edgedefault="directed">',
    ]
    for e in store.entities():
        out.append(f"    <node id={quoteattr(e.entity_id)}>")
        out.append(f'      <data key="name">{escape(e.name)}</data>')
        out.append(f'      <data key="type">{escape(e.type)}</data>')
        out.append(f'      <data key="community">{escape(community.get(e.entity_id, ""))}</data>')
        out.append(f'      <data key="degree">{e.degree}</data>')
        out.append("    </node>")
    for r in store.relations():
        out.append(
            f"    <edge id={quoteattr(r.relation_id)} source={quoteattr(r.source_id)} target={quoteattr(r.target_id)}>"
        )
        out.append(f'      <data key="rel">{escape(r.type)}</data>')
        out.append(f'      <data key="weight">{r.weight}</data>')
        out.append("    </edge>")
    out += ["  </graph>", "</graphml>"]
    return storable("\n".join(out)) + "\n"  # XML allows no control characters
