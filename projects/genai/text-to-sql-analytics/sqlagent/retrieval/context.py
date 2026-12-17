# Author: Animesh Kumar Dubey

"""Turn retrieval hits into a compact schema context for the generator.

1. Tables are scored from the hits that point at them (a table or column document counts
   most, then metrics, examples and definitions), and the best ``CONTEXT_MAX_TABLES`` are
   kept.
2. The kept tables are connected through the join graph of the semantic layer (shortest
   paths), so a question about "revenue by store region" also gets order_items and orders.
3. The prompt lists each table with its alias and columns (types, descriptions, and the
   distinct values of low-cardinality columns), the joins between the kept tables, the
   retrieved metrics and definitions with their exact SQL, and the best verified examples.
4. If the text exceeds ``CONTEXT_TOKEN_BUDGET`` (estimated tokens), it is shrunk in steps:
   descriptions of columns no hit pointed at are dropped, then examples, then definitions,
   then column descriptions altogether.
"""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any

from ..semantic import SemanticLayer
from ..text import estimate_tokens
from .documents import SchemaDoc
from .index import Hit

KIND_WEIGHT = {"table": 1.0, "column": 0.8, "metric": 0.7, "example": 0.5, "definition": 0.4}


@dataclass
class SchemaContext:
    question: str
    tables: list[str]
    metrics: list[str]
    definitions: list[str]
    examples: list[dict[str, str]]
    prompt: str
    tokens: int
    hits: list[Hit] = field(default_factory=list, repr=False)
    shrink_steps: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "tables": self.tables,
            "metrics": self.metrics,
            "definitions": self.definitions,
            "examples": [e["example_id"] for e in self.examples],
            "tokens": self.tokens,
            "shrink_steps": self.shrink_steps,
            "top_hits": [
                {
                    "doc_id": h.doc.doc_id,
                    "score": round(h.score, 5),
                    "keyword_rank": h.keyword_rank,
                    "vector_rank": h.vector_rank,
                }
                for h in self.hits[:10]
            ],
        }


def join_graph(layer: SemanticLayer) -> dict[str, set[str]]:
    graph: dict[str, set[str]] = defaultdict(set)
    for rel in layer.relationships:
        graph[rel.left].add(rel.right)
        graph[rel.right].add(rel.left)
    return graph


def shortest_path(graph: dict[str, set[str]], start: str, goal: str) -> list[str]:
    seen = {start: ""}
    queue = deque([start])
    while queue:
        node = queue.popleft()
        if node == goal:
            path = [node]
            while seen[path[-1]]:
                path.append(seen[path[-1]])
            return path[::-1]
        for nxt in sorted(graph.get(node, ())):
            if nxt not in seen:
                seen[nxt] = node
                queue.append(nxt)
    return []


def connect_tables(layer: SemanticLayer, tables: list[str]) -> list[str]:
    """Add the tables on the join paths between the selected ones (order kept, extras last)."""
    if len(tables) < 2:
        return list(tables)
    graph = join_graph(layer)
    out = list(dict.fromkeys(tables))
    anchor = out[0]
    for table in list(out[1:]):
        for step in shortest_path(graph, anchor, table):
            if step not in out:
                out.append(step)
    return out


def score_tables(hits: list[Hit]) -> dict[str, float]:
    scores: dict[str, float] = defaultdict(float)
    for hit in hits:
        weight = KIND_WEIGHT.get(hit.doc.kind, 0.3)
        for table in hit.doc.tables:
            scores[table] += hit.score * weight
    return dict(scores)


def build_context(
    question: str,
    hits: list[Hit],
    layer: SemanticLayer,
    *,
    max_tables: int = 6,
    max_examples: int = 3,
    token_budget: int = 1800,
    values: dict[tuple[str, str], list[str]] | None = None,
) -> SchemaContext:
    values = values or {}
    scores = score_tables(hits)
    ranked = sorted(scores, key=lambda t: (-scores[t], t))
    top = scores[ranked[0]] if ranked else 0.0
    chosen = [t for t in ranked if scores[t] >= 0.2 * top][:max_tables]
    metrics = [h.doc.payload["name"] for h in hits if h.doc.kind == "metric"][:3]
    definitions = [h.doc.payload["name"] for h in hits if h.doc.kind == "definition"][:3]
    if metrics:
        chosen = list(dict.fromkeys(["order_items", "orders", *chosen]))
    tables = connect_tables(layer, chosen)[: max_tables + 2]
    examples = [
        {"example_id": h.doc.payload["example_id"], "question": h.doc.title, "sql": h.doc.payload["sql"]}
        for h in hits
        if h.doc.kind == "example"
    ][:max_examples]
    hit_columns = {h.doc.doc_id.split(":", 1)[1] for h in hits if h.doc.kind == "column"}

    steps: list[str] = []
    options = {
        "all_descriptions": True,
        "examples": len(examples),
        "definitions": len(definitions),
        "descriptions": True,
    }

    def render() -> str:
        return _render(
            layer,
            tables,
            metrics,
            definitions[: options["definitions"]],
            examples[: options["examples"]],
            hit_columns,
            values,
            options,
        )

    text = render()
    for step, change in (
        ("dropped descriptions of columns no hit pointed at", {"all_descriptions": False}),
        ("kept one example", {"examples": min(1, len(examples))}),
        ("dropped examples", {"examples": 0}),
        ("dropped definitions", {"definitions": 0}),
        ("dropped column descriptions", {"descriptions": False}),
    ):
        if estimate_tokens(text) <= token_budget:
            break
        options.update(change)
        steps.append(step)
        text = render()
    return SchemaContext(
        question,
        tables,
        metrics,
        definitions[: options["definitions"]],
        examples[: options["examples"]],
        text,
        estimate_tokens(text),
        hits,
        steps,
    )


def _render(
    layer: SemanticLayer,
    tables: list[str],
    metrics: list[str],
    definitions: list[str],
    examples: list[dict[str, str]],
    hit_columns: set[str],
    values: dict[tuple[str, str], list[str]],
    options: dict[str, Any],
) -> str:
    lines = ["Tables (PostgreSQL; refer to them by these names and aliases):"]
    for name in tables:
        table = layer.tables[name]
        scoped = " Rows are filtered to the caller's store region." if table.tenant_scoped else ""
        lines.append(f"{name} {table.alias} -- {table.description}{scoped}")
        for col in table.columns:
            line = f"  {col.name} {col.type}"
            key = f"{name}.{col.name}"
            if options["descriptions"] and (options["all_descriptions"] or key in hit_columns):
                line += f": {col.description}"
            known = values.get((name, col.name), [])
            if known and len(known) <= 12 and options["descriptions"]:
                line += f" [{', '.join(known)}]"
            lines.append(line)
    joins = [r for r in layer.relationships if r.left in tables and r.right in tables]
    if joins:
        lines.append("Joins:")
        lines.extend(f"  {r.on}" + ("  (LEFT JOIN)" if r.kind == "left" else "") for r in joins)
    lines.append(
        "Rules: revenue, units, orders and customers count completed orders only (o.status = 'completed'); "
        f"today is {layer.as_of_date.isoformat()}; data starts {layer.data_starts.isoformat()}."
    )
    if metrics:
        lines.append("Metrics (use exactly this SQL):")
        for name in metrics:
            m = layer.metrics[name]
            lines.append(f"  {name}: {m.sql} -- {m.description}")
    if definitions:
        lines.append("Definitions:")
        for name in definitions:
            d = layer.definitions[name]
            lines.append(f"  {name}: {d.description} SQL: {d.sql}")
    if examples:
        lines.append("Verified examples:")
        for ex in examples:
            lines.append(f"  Q: {ex['question']}")
            lines.append("  SQL: " + " ".join(ex["sql"].split()))
    return "\n".join(lines)


def docs_by_id(docs: list[SchemaDoc]) -> dict[str, SchemaDoc]:
    return {d.doc_id: d for d in docs}
