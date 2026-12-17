# Author: Animesh Kumar Dubey

"""Retrieval documents: one per table, column, metric, business definition and verified
example. Column documents carry the column's distinct values when they are few (read
from the warehouse at start-up), so a question that names "Electronics" or "West" finds
products.category or stores.store_region even though it never names the column."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ..guard import tables_in
from ..semantic import Example, SemanticLayer


@dataclass(frozen=True)
class SchemaDoc:
    doc_id: str
    kind: str  # table, column, metric, definition, example
    title: str
    content: str
    tables: tuple[str, ...] = ()
    payload: dict[str, Any] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return f"{self.title}\n{self.content}"


def metric_tables(layer: SemanticLayer, name: str) -> tuple[str, ...]:
    metric = layer.metrics[name]
    tables = ["order_items", "orders"]
    if metric.needs_returns:
        tables.append("returns")
    if metric.needs_products:
        tables.append("products")
    return tuple(tables)


def example_doc(example: Example) -> SchemaDoc:
    tables = tuple(sorted(example.tables or tables_in(example.sql)))
    return SchemaDoc(
        f"example:{example.example_id}",
        "example",
        example.question,
        f"Verified example question: {example.question}",
        tables,
        {"sql": example.sql, "source": example.source, "example_id": example.example_id},
    )


def build_documents(
    layer: SemanticLayer,
    examples: list[Example],
    values: dict[tuple[str, str], list[str]] | None = None,
    max_values: int = 30,
) -> list[SchemaDoc]:
    values = values or {}
    docs: list[SchemaDoc] = []
    for table in layer.tables.values():
        cols = ", ".join(c.name for c in table.columns)
        docs.append(
            SchemaDoc(
                f"table:{table.name}",
                "table",
                f"Table {table.name}",
                f"{table.name} ({table.alias}): {table.description} Grain: {table.grain}. Columns: {cols}.",
                (table.name,),
                {"alias": table.alias},
            )
        )
        for col in table.columns:
            content = f"Column {col.name} of table {table.name} ({col.type}): {col.description}"
            known = values.get((table.name, col.name), [])
            if known and len(known) <= max_values:
                content += " Values: " + ", ".join(known) + "."
            docs.append(
                SchemaDoc(
                    f"column:{table.name}.{col.name}",
                    "column",
                    f"{table.name}.{col.name}",
                    content,
                    (table.name,),
                    {"column": col.name, "type": col.type, "values": known[:max_values]},
                )
            )
    for metric in layer.metrics.values():
        docs.append(
            SchemaDoc(
                f"metric:{metric.name}",
                "metric",
                f"Metric {metric.label}",
                f"{metric.name} ({metric.label}): {metric.description} Also called: {', '.join(metric.synonyms)}.",
                metric_tables(layer, metric.name),
                {"name": metric.name, "sql": metric.sql},
            )
        )
    for definition in layer.definitions.values():
        docs.append(
            SchemaDoc(
                f"definition:{definition.name}",
                "definition",
                f"Definition {definition.label}",
                f"{definition.name} ({definition.label}): {definition.description} "
                f"Also called: {', '.join(definition.synonyms)}.",
                definition.tables
                or tuple(sorted(tables_in(f"SELECT 1 FROM orders o WHERE {definition.sql}") or {"orders"})),
                {"name": definition.name, "sql": definition.sql},
            )
        )
    docs.extend(example_doc(e) for e in examples)
    return docs
