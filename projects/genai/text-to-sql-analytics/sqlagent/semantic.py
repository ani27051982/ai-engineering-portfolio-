# Author: Animesh Kumar Dubey

"""The semantic layer (semantic/semantic_layer.yaml) and the verified examples
(semantic/examples.yaml), loaded into typed objects.

The semantic layer is the single source of truth for table and column descriptions,
joins, metric SQL, business definitions, dimensions, unsupported topics and the tenancy
rule. Retrieval indexes it, the stand-in generator plans with it, the SQL guard takes its
table list and tenant predicates from it, and the API serves it at GET /schema.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from functools import cached_property
from pathlib import Path
from typing import Any

import yaml

from .config import PROJECT_ROOT

SEMANTIC_PATH = PROJECT_ROOT / "semantic" / "semantic_layer.yaml"
EXAMPLES_PATH = PROJECT_ROOT / "semantic" / "examples.yaml"


@dataclass(frozen=True)
class Column:
    table: str
    name: str
    type: str
    description: str


@dataclass(frozen=True)
class TableInfo:
    name: str
    alias: str
    description: str
    grain: str
    columns: tuple[Column, ...]
    tenant_scoped: bool


@dataclass(frozen=True)
class Relationship:
    left: str
    right: str
    on: str
    kind: str = "inner"


@dataclass(frozen=True)
class Metric:
    name: str
    label: str
    description: str
    sql: str
    synonyms: tuple[str, ...]
    format: str
    needs_returns: bool = False
    needs_products: bool = False


@dataclass(frozen=True)
class Definition:
    name: str
    label: str
    description: str
    sql: str
    synonyms: tuple[str, ...]
    tables: tuple[str, ...] = ()


@dataclass(frozen=True)
class Dimension:
    name: str
    sql: str
    table: str
    synonyms: tuple[str, ...]
    time: str | None = None


@dataclass(frozen=True)
class Example:
    example_id: str
    question: str
    sql: str
    tables: tuple[str, ...] = ()
    source: str = "curated"


@dataclass
class SemanticLayer:
    version: int
    as_of_date: date
    data_starts: date
    tables: dict[str, TableInfo]
    relationships: list[Relationship]
    metrics: dict[str, Metric]
    definitions: dict[str, Definition]
    dimensions: dict[str, Dimension]
    unsupported: dict[str, str]
    regions: tuple[str, ...]
    scoped_tables: dict[str, str]
    raw: dict[str, Any] = field(repr=False, default_factory=dict)

    @cached_property
    def alias_to_table(self) -> dict[str, str]:
        return {t.alias: t.name for t in self.tables.values()}

    def column_names(self, table: str) -> list[str]:
        return [c.name for c in self.tables[table].columns]

    def all_columns(self) -> list[Column]:
        return [c for t in self.tables.values() for c in t.columns]

    def unsupported_topic(self, question: str) -> str | None:
        """The reason a question is outside the warehouse, when it names an unsupported topic."""
        text = question.lower()
        for term, reason in sorted(self.unsupported.items(), key=lambda kv: -len(kv[0])):
            if re.search(rf"(?<![a-z0-9]){re.escape(term)}(?:s|es)?(?![a-z0-9])", text):
                return reason
        return None

    def to_dict(self) -> dict[str, Any]:
        """The shape GET /schema returns."""
        return {
            "version": self.version,
            "as_of_date": self.as_of_date.isoformat(),
            "data_starts": self.data_starts.isoformat(),
            "tables": [
                {
                    "name": t.name,
                    "alias": t.alias,
                    "description": t.description,
                    "grain": t.grain,
                    "tenant_scoped": t.tenant_scoped,
                    "columns": [{"name": c.name, "type": c.type, "description": c.description} for c in t.columns],
                }
                for t in self.tables.values()
            ],
            "relationships": [
                {"left": r.left, "right": r.right, "on": r.on, "kind": r.kind} for r in self.relationships
            ],
            "metrics": [
                {
                    "name": m.name,
                    "label": m.label,
                    "description": m.description,
                    "sql": m.sql,
                    "format": m.format,
                    "synonyms": list(m.synonyms),
                }
                for m in self.metrics.values()
            ],
            "definitions": [
                {"name": d.name, "label": d.label, "description": d.description, "sql": d.sql}
                for d in self.definitions.values()
            ],
            "dimensions": [
                {"name": d.name, "sql": d.sql, "table": d.table, "time": d.time} for d in self.dimensions.values()
            ],
            "tenancy": {"regions": list(self.regions), "scoped_tables": sorted(self.scoped_tables)},
        }


def load_semantic_layer(path: Path = SEMANTIC_PATH) -> SemanticLayer:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    aliases = raw["aliases"]
    scoped = dict(raw["tenancy"]["scoped_tables"])
    tables = {}
    for name, spec in raw["tables"].items():
        columns = tuple(Column(name, col, str(c["type"]), str(c["description"])) for col, c in spec["columns"].items())
        tables[name] = TableInfo(name, aliases[name], spec["description"], spec["grain"], columns, name in scoped)
    metrics = {
        name: Metric(
            name,
            m["label"],
            m["description"],
            m["sql"],
            tuple(m.get("synonyms", ())),
            m.get("format", "number"),
            bool(m.get("needs_returns", False)),
            bool(m.get("needs_products", False)),
        )
        for name, m in raw["metrics"].items()
    }
    definitions = {
        name: Definition(
            name, d["label"], d["description"], d["sql"], tuple(d.get("synonyms", ())), tuple(d.get("tables", ()))
        )
        for name, d in raw["definitions"].items()
    }
    dimensions = {
        name: Dimension(name, d["sql"], d["table"], tuple(d.get("synonyms", ())), d.get("time"))
        for name, d in raw["dimensions"].items()
    }
    layer = SemanticLayer(
        version=int(raw["version"]),
        as_of_date=date.fromisoformat(str(raw["as_of_date"])),
        data_starts=date.fromisoformat(str(raw["data_starts"])),
        tables=tables,
        relationships=[
            Relationship(r["left"], r["right"], r["join"], r.get("kind", "inner")) for r in raw["relationships"]
        ],
        metrics=metrics,
        definitions=definitions,
        dimensions=dimensions,
        unsupported={str(k): str(v) for k, v in raw.get("unsupported", {}).items()},
        regions=tuple(raw["tenancy"]["regions"]),
        scoped_tables=scoped,
        raw=raw,
    )
    for rel in layer.relationships:
        if rel.left not in tables or rel.right not in tables:
            raise ValueError(f"relationship names an unknown table: {rel}")
    for dim in dimensions.values():
        if dim.table not in tables:
            raise ValueError(f"dimension {dim.name} names an unknown table {dim.table}")
    return layer


def load_examples(path: Path = EXAMPLES_PATH) -> list[Example]:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    out = []
    for item in raw["examples"]:
        out.append(
            Example(str(item["id"]), item["question"].strip(), item["sql"].strip(), tuple(item.get("tables", ())))
        )
    ids = [e.example_id for e in out]
    if len(set(ids)) != len(ids):
        raise ValueError("duplicate example ids")
    return out
