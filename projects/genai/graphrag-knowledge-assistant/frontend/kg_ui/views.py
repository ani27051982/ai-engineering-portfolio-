# Author: Animesh Kumar Dubey

"""Pure helpers that turn API bodies into tables, graphs and labels (no Streamlit calls, so unit-testable)."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any

import pandas as pd

# Colours per entity type in the graph views; unknown types fall back to grey.
TYPE_COLOURS = {
    "PERSON": "#dbeafe",
    "TEAM": "#dcfce7",
    "SERVICE": "#ccfbf1",
    "PROJECT": "#fef9c3",
    "DECISION": "#ede9fe",
    "INCIDENT": "#fee2e2",
    "VENDOR": "#ffedd5",
    "TECHNOLOGY": "#e0e7ff",
}
DEFAULT_COLOUR = "#f3f4f6"
FOCUS_COLOUR = "#0f766e"

COMPONENTS = ("store", "cache", "embedder", "extractor", "reporter", "generator")
METRICS = ("fact_recall", "evidence_recall", "citation_validity", "refusal_correctness")
METRIC_LABELS = {
    "fact_recall": "Fact recall",
    "evidence_recall": "Evidence recall",
    "citation_validity": "Citation validity",
    "refusal_correctness": "Refusal correctness",
}
MODE_HELP = {
    "auto": "Routes each question: local for named entities, global for thematic questions, naive otherwise.",
    "naive": "Vector search over chunks only, no graph.",
    "local": "Starts at the entities the question names and walks their relations (multi-hop).",
    "global": "Map-reduce over community reports, for questions about the whole corpus.",
}


def is_stand_in(name: object) -> bool:
    return isinstance(name, str) and "stand-in" in name


def stand_in_components(ready: Mapping[str, Any]) -> list[str]:
    """The components the API reports as offline stand-ins (no model provider configured)."""
    return [c for c in ("embedder", "extractor", "reporter", "generator") if is_stand_in(ready.get(c))]


def components_frame(ready: Mapping[str, Any]) -> pd.DataFrame:
    rows = []
    for name in COMPONENTS:
        value = ready.get(name)
        if value is None:
            continue
        check = ready.get("checks", {}).get(name)
        status = "reachable" if check is True else "unreachable" if check is False else ""
        rows.append(
            {
                "Component": name,
                "Implementation": value,
                "Stand-in": "yes" if is_stand_in(value) else "no",
                "Check": status,
            }
        )
    return pd.DataFrame(rows, columns=["Component", "Implementation", "Stand-in", "Check"])


# ---- graphs (Graphviz DOT, drawn in the browser by st.graphviz_chart) ------------------------------


def _esc(text: object) -> str:
    return str(text).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")


def _q(text: object) -> str:
    """A DOT string literal."""
    return f'"{_esc(text)}"'


def _node(node_id: str, name: str, entity_type: str | None, focus: bool = False) -> str:
    # the two-line label (name, then type) uses DOT's own line break escape
    label = f"{_esc(name)}\\n{_esc(entity_type.lower())}" if entity_type else _esc(name)
    fill = FOCUS_COLOUR if focus else TYPE_COLOURS.get(entity_type or "", DEFAULT_COLOUR)
    font = "white" if focus else "#111827"
    return f'  {_q(node_id)} [label="{label}", fillcolor="{fill}", fontcolor="{font}"];'


def _header(rankdir: str) -> list[str]:
    return [
        "digraph G {",
        f"  rankdir={rankdir};",
        '  bgcolor="transparent";',
        '  node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=11, color="#9ca3af"];',
        '  edge [fontname="Helvetica", fontsize=9, color="#6b7280", fontcolor="#374151"];',
    ]


def neighbourhood_dot(entity: Mapping[str, Any], second_hop: Mapping[str, Mapping[str, Any]] | None = None) -> str:
    """The entity, its neighbours and (optionally) their neighbours, edges labelled with the relation type.

    ``second_hop`` maps a neighbour's id to its own ``GET /entities/{id}`` body.
    """
    lines = _header("LR")
    nodes: dict[str, tuple[str, str | None]] = {}
    edges: dict[str, tuple[str, str, str]] = {}
    focus = str(entity["id"])
    nodes[focus] = (str(entity["name"]), entity.get("type"))

    def add(centre: str, body: Mapping[str, Any]) -> None:
        for n in body.get("neighbours", []):
            other = n["entity"]
            other_id = str(other["id"])
            nodes.setdefault(other_id, (str(other.get("name") or other_id), other.get("type")))
            src, dst = (centre, other_id) if n.get("direction") == "out" else (other_id, centre)
            edges.setdefault(str(n["relation_id"]), (src, dst, str(n["type"])))

    add(focus, entity)
    for neighbour_id, body in (second_hop or {}).items():
        add(str(neighbour_id), body)
    for node_id, (name, entity_type) in nodes.items():
        lines.append(_node(node_id, name, entity_type, focus=node_id == focus))
    for src, dst, rel in edges.values():
        lines.append(f"  {_q(src)} -> {_q(dst)} [label={_q(rel)}];")
    lines.append("}")
    return "\n".join(lines)


def path_dot(entity_path: Iterable[Mapping[str, Any]], path_relations: Iterable[Mapping[str, Any]]) -> str:
    """The entity path a local answer walked, with the relations between the entities (by name)."""
    lines = _header("LR")
    names: dict[str, str] = {}
    for i, ent in enumerate(entity_path):
        names[str(ent["name"])] = str(ent["id"])
        lines.append(_node(str(ent["id"]), str(ent["name"]), ent.get("type"), focus=i == 0))
    for rel in path_relations:
        src, dst = str(rel["source"]), str(rel["target"])
        for name in (src, dst):
            if name not in names:
                names[name] = f"name:{name}"
                lines.append(_node(names[name], name, None))
        lines.append(f"  {_q(names[src])} -> {_q(names[dst])} [label={_q(rel['type'])}];")
    lines.append("}")
    return "\n".join(lines)


# ---- answers ---------------------------------------------------------------------------------------

_CITE = re.compile(r"\s*\[(\d+)\]")


# an underscore inside a word (MIN_SUPPORT) is not Markdown
_MARKDOWN = re.compile(r"([\\`*\[\]<>$~]|(?<!\w)_|_(?!\w))")


def plain(text: object) -> str:
    """Text from documents or a model, for a Markdown element: an image or link in it stays text, so
    a document cannot make a reader's browser call an address."""
    return _MARKDOWN.sub(r"\\\1", str(text))


def strip_citations(answer: str) -> str:
    return _CITE.sub("", answer).strip()


def answer_markdown(result: Mapping[str, Any]) -> str:
    """The answer with its [n] markers as superscript-style bold references."""
    answer = str(result.get("answer", ""))
    parts, end = [], 0
    for m in _CITE.finditer(answer):
        parts += [plain(answer[end : m.start()]), f" **[{m.group(1)}]**"]
        end = m.end()
    return "".join([*parts, plain(answer[end:])]).strip()


def route_label(result: Mapping[str, Any], asked: str) -> str:
    mode = result.get("mode")
    if asked == "auto":
        return f"auto routed to {mode} ({result.get('routed_by')}: {plain(result.get('route_reason'))})"
    return f"{mode} (chosen by you)"


def compare_frame(results: Mapping[str, Mapping[str, Any]]) -> pd.DataFrame:
    """One row per asked mode: what each mode did with the same question."""
    rows = []
    for asked, r in results.items():
        citations = r.get("citations", [])
        rows.append(
            {
                "Asked": asked,
                "Answered with": r.get("mode"),
                "Refused": bool(r.get("refused")),
                "Support": r.get("support"),
                "Citations": len(citations),
                "Grounded": sum(1 for c in citations if c.get("grounded")),
                "Prompt tokens (est.)": r.get("prompt_tokens_estimate"),
                "Latency (ms)": r.get("latency_ms"),
                "Cache": r.get("cache") or "",
            }
        )
    return pd.DataFrame(rows)


def citations_frame(result: Mapping[str, Any]) -> pd.DataFrame:
    rows = [
        {
            "n": c.get("n"),
            "Document": c.get("title"),
            "Section": c.get("section"),
            "Chunk": c.get("chunk_id"),
            "Grounded": bool(c.get("grounded")),
            "Snippet": c.get("snippet"),
        }
        for c in result.get("citations", [])
    ]
    return pd.DataFrame(rows, columns=["n", "Document", "Section", "Chunk", "Grounded", "Snippet"])


# ---- entities and communities ----------------------------------------------------------------------


def entities_frame(entities: Iterable[Mapping[str, Any]]) -> pd.DataFrame:
    rows = [
        {
            "Name": e["name"],
            "Type": e["type"],
            "Degree": e["degree"],
            "Aliases": ", ".join(e.get("aliases") or []),
            "Description": e.get("description", ""),
        }
        for e in entities
    ]
    return pd.DataFrame(rows, columns=["Name", "Type", "Degree", "Aliases", "Description"])


def type_counts(entities: Iterable[Mapping[str, Any]]) -> pd.DataFrame:
    frame = pd.DataFrame([{"Type": e["type"]} for e in entities], columns=["Type"])
    return (
        frame.value_counts().rename("Entities").reset_index().sort_values(["Entities", "Type"], ascending=[False, True])
    )


def relations_frame(entity: Mapping[str, Any]) -> pd.DataFrame:
    rows = []
    for n in entity.get("neighbours", []):
        other = n["entity"].get("name") or n["entity"]["id"]
        arrow = f"{entity['name']} → {other}" if n.get("direction") == "out" else f"{other} → {entity['name']}"
        rows.append(
            {
                "Relation": n["type"],
                "Between": arrow,
                "Weight": n.get("weight"),
                "Evidence": n.get("description", ""),
                "Chunks": ", ".join(n.get("chunk_ids") or []),
            }
        )
    return pd.DataFrame(rows, columns=["Relation", "Between", "Weight", "Evidence", "Chunks"])


def communities_frame(communities: Iterable[Mapping[str, Any]]) -> pd.DataFrame:
    rows = [
        {
            "Community": c["id"],
            "Level": c["level"],
            "Title": c.get("title") or "(no report yet)",
            "Members": c["size"],
            "Rating": c.get("rating"),
            "Findings": c.get("findings", 0),
            "Parent": c.get("parent_id") or "",
        }
        for c in communities
    ]
    return pd.DataFrame(rows, columns=["Community", "Level", "Title", "Members", "Rating", "Findings", "Parent"])


def community_label(c: Mapping[str, Any]) -> str:
    return f"{c['id']} · {c.get('title') or 'no report yet'}"


# ---- evaluation ------------------------------------------------------------------------------------


def overall_frame(report: Mapping[str, Any]) -> pd.DataFrame:
    rows = []
    for mode, agg in report.get("overall", {}).items():
        row: dict[str, Any] = {"Mode": mode, "Questions": agg.get("questions")}
        for m in METRICS:
            row[METRIC_LABELS[m]] = agg.get(m)
        row["Prompt tokens (mean)"] = agg.get("mean_prompt_tokens")
        row["Latency mean (ms)"] = agg.get("mean_latency_ms")
        row["Latency p95 (ms)"] = agg.get("p95_latency_ms")
        rows.append(row)
    return pd.DataFrame(rows)


def metrics_long(report: Mapping[str, Any]) -> pd.DataFrame:
    """Overall quality metrics in long form (mode, metric, value) for a grouped bar chart."""
    rows = [
        {"Mode": mode, "Metric": METRIC_LABELS[m], "Value": agg.get(m)}
        for mode, agg in report.get("overall", {}).items()
        for m in METRICS
        if agg.get(m) is not None
    ]
    return pd.DataFrame(rows, columns=["Mode", "Metric", "Value"])


def by_type_long(report: Mapping[str, Any], metric: str) -> pd.DataFrame:
    rows = [
        {"Mode": mode, "Question type": qtype, "Value": agg.get(metric), "Questions": agg.get("questions")}
        for mode, types in report.get("by_type", {}).items()
        for qtype, agg in types.items()
    ]
    return pd.DataFrame(rows, columns=["Mode", "Question type", "Value", "Questions"])


def routing_frame(report: Mapping[str, Any]) -> pd.DataFrame:
    routing = report.get("routing", {})
    modes = sorted({m for counts in routing.values() for m in counts})
    rows = [{"Question type": qtype, **{m: counts.get(m, 0) for m in modes}} for qtype, counts in routing.items()]
    return pd.DataFrame(rows, columns=["Question type", *modes])


def is_miss(q: Mapping[str, Any]) -> bool:
    """A question a mode got wrong: a wrong refusal decision, or missing facts or evidence."""
    if not q.get("refusal_correct", True):
        return True
    return any(q.get(m) is not None and q[m] < 1.0 for m in ("fact_recall", "evidence_recall"))


def questions_frame(
    report: Mapping[str, Any], mode: str | None = None, qtype: str | None = None, misses_only: bool = False
) -> pd.DataFrame:
    rows = []
    for q in report.get("questions", []):
        if (mode and q.get("mode") != mode) or (qtype and q.get("type") != qtype):
            continue
        if misses_only and not is_miss(q):
            continue
        rows.append(
            {
                "Question": q.get("id"),
                "Type": q.get("type"),
                "Mode": q.get("mode"),
                "Routed to": q.get("routed_to"),
                "Refused": q.get("refused"),
                "Refusal correct": q.get("refusal_correct"),
                "Fact recall": q.get("fact_recall"),
                "Evidence recall": q.get("evidence_recall"),
                "Citations": q.get("citations"),
                "Prompt tokens": q.get("prompt_tokens"),
                "Answer": q.get("answer"),
            }
        )
    return pd.DataFrame(rows)
