# Author: Animesh Kumar Dubey

"""The natural-language answer and the chart suggestion for a query result.

The summary is a template by default (deterministic, built only from the result). With
SUMMARY_USE_LLM=true and a model configured, the model writes it instead, and every
number in its text is checked against the result: a summary with a number the result
does not contain is discarded for the template one.

The chart suggestion is a small Vega-Lite spec: a line chart when the first column is a
time period, a bar chart for one category and one measure, a single number for a 1 x 1
result, and a plain table otherwise.
"""

from __future__ import annotations

import json
import re
from typing import Any

from .executor import QueryResult
from .llm.base import ChatModel, LLMError
from .prompts import load_prompt
from .semantic import SemanticLayer
from .text import storable

VEGA_SCHEMA = "https://vega.github.io/schema/vega-lite/v5.json"
TIME_COLUMNS = {"month", "week", "quarter", "year", "day", "date", "order_date", "period"}
PERCENT_HINTS = ("rate", "share", "growth", "percent", "ratio")  # stored between 0 and 1
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}")
_NUMBER_RE = re.compile(r"-?\d[\d,]*(?:\.\d+)?%?")


def is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def column_format(name: str, layer: SemanticLayer | None) -> str:
    lowered = name.lower()
    if layer is not None and lowered in layer.metrics:
        return layer.metrics[lowered].format
    if lowered.endswith("_pct"):  # the warehouse stores these as 25 for 25%
        return "percent_points"
    if any(h in lowered for h in PERCENT_HINTS):
        return "percent"
    if any(h in lowered for h in ("revenue", "margin", "refund", "discount", "value", "sales", "amount")):
        return "currency"
    return "number"


def format_value(value: Any, fmt: str) -> str:
    if value is None:
        return "no value"
    if not is_number(value):
        return str(value)
    if fmt == "percent" and abs(value) <= 10:
        return f"{value * 100:.2f}%"
    if fmt == "percent_points":
        return f"{value:,.2f}".rstrip("0").rstrip(".") + "%"
    if fmt == "currency":
        return f"{value:,.2f}"
    if float(value).is_integer():
        return f"{int(value):,}"
    return f"{value:,.2f}"


def _label(name: str, layer: SemanticLayer | None) -> str:
    if layer is not None and name in layer.metrics:
        return layer.metrics[name].label
    return name.replace("_", " ").capitalize()


def _measure_index(result: QueryResult) -> int | None:
    for i in range(len(result.columns) - 1, -1, -1):
        if any(is_number(row[i]) for row in result.rows) and result.columns[i].lower() not in TIME_COLUMNS:
            return i
    return None


def _is_time_column(result: QueryResult, i: int) -> bool:
    name = result.columns[i].lower()
    if name in TIME_COLUMNS or name.endswith(("_month", "_week", "_date")):
        return True
    values = [row[i] for row in result.rows if row[i] is not None]
    return bool(values) and all(isinstance(v, str) and _DATE_RE.match(v) for v in values)


def template_summary(question: str, result: QueryResult, layer: SemanticLayer | None = None) -> str:
    if result.row_count == 0:
        return "The query ran but returned no rows for this question."
    cols = result.columns
    if result.row_count == 1:
        row = result.rows[0]
        parts = [
            f"{_label(c, layer)}: {format_value(v, column_format(c, layer))}" for c, v in zip(cols, row, strict=True)
        ]
        return "; ".join(parts) + "."
    measure = _measure_index(result)
    note = " Only the first rows are shown." if result.truncated else ""
    if measure is None or measure == 0:
        return f"{result.row_count} rows.{note}"
    fmt = column_format(cols[measure], layer)
    label = _label(cols[measure], layer)
    key_cols = list(range(measure)) if measure > 0 else [0]

    def name(row: list[Any]) -> str:
        return ", ".join(str(row[i]) for i in key_cols)

    numeric_rows = [r for r in result.rows if is_number(r[measure])]
    if not numeric_rows:
        return f"{result.row_count} rows.{note}"
    if _is_time_column(result, 0):
        first, last = result.rows[0], result.rows[-1]
        top = max(numeric_rows, key=lambda r: r[measure])
        return (
            f"{label} over {result.row_count} periods, from {format_value(first[measure], fmt)} in {name(first)} "
            f"to {format_value(last[measure], fmt)} in {name(last)}; the highest was "
            f"{format_value(top[measure], fmt)} in {name(top)}.{note}"
        )
    top = max(numeric_rows, key=lambda r: r[measure])
    low = min(numeric_rows, key=lambda r: r[measure])
    return (
        f"{result.row_count} rows. The highest {label.lower()} is {name(top)} with "
        f"{format_value(top[measure], fmt)}; the lowest is {name(low)} with {format_value(low[measure], fmt)}.{note}"
    )


def numbers_grounded(summary: str, result: QueryResult, question: str = "") -> bool:
    """True when every number in the summary appears in the result (allowing rounding,
    thousands separators and percentages), in the question, or is a small count."""
    allowed: list[float] = [float(result.row_count)]
    for row in result.rows:
        for v in row:
            if is_number(v):
                allowed += [float(v), float(v) * 100]
            elif isinstance(v, str):
                allowed += [float(x) for x in re.findall(r"\d+(?:\.\d+)?", v)]
    allowed += [float(x) for x in re.findall(r"\d+(?:\.\d+)?", question)]
    for token in _NUMBER_RE.findall(summary):
        value = float(token.rstrip("%").replace(",", ""))
        if abs(value) <= 12 and float(value).is_integer():
            continue
        if not any(abs(value - a) <= max(0.006, abs(a) * 0.0051) for a in allowed):
            return False
    return True


def llm_summary(model: ChatModel, question: str, sql: str, result: QueryResult, definitions: list[str]) -> str | None:
    prompt = load_prompt("summarize")
    head = result.rows[:20]
    table = "\n".join([" | ".join(result.columns)] + [" | ".join(str(v) for v in row) for row in head])
    text = prompt.render(
        question=question,
        sql=sql,
        definitions=", ".join(definitions) or "none",
        row_count=result.row_count,
        truncated=str(result.truncated).lower(),
        table=table,
    )
    try:
        response = model.complete(text, prompt_version=prompt.version, json_mode=True, max_tokens=300)
    except LLMError:
        return None
    match = re.search(r'"summary"\s*:\s*("(?:[^"\\]|\\.)*")', response.text)
    if not match:
        return None
    try:
        summary = " ".join(storable(json.loads(match.group(1), strict=False)).split())
    except ValueError:
        return None
    return summary if summary and numbers_grounded(summary, result, question) else None


def _vega_type(result: QueryResult, i: int) -> str:
    if _is_time_column(result, i):
        name = result.columns[i].lower()
        return (
            "ordinal"
            if name in {"year", "fiscal_quarter", "quarter"} and not isinstance(result.rows[0][i], str)
            else "temporal"
        )
    if any(is_number(row[i]) for row in result.rows):
        return "quantitative"
    return "nominal"


def suggest_chart(result: QueryResult, layer: SemanticLayer | None = None) -> dict[str, Any]:
    cols = result.columns
    if result.row_count == 0:
        return {"kind": "table", "reason": "no rows"}
    if result.row_count == 1 and len(cols) == 1:
        return {"kind": "number", "field": cols[0], "format": column_format(cols[0], layer)}
    measure = _measure_index(result)
    if measure is None or measure == 0 or result.row_count < 2:
        return {"kind": "table", "reason": "no measure to plot" if measure in (None, 0) else "one row"}
    x = cols[0]
    y = cols[measure]
    values = [dict(zip(cols, row, strict=True)) for row in result.rows]
    y_fmt = column_format(y, layer)
    y_axis: dict[str, Any] = {"field": y, "type": "quantitative", "title": _label(y, layer)}
    if y_fmt == "percent":
        y_axis["axis"] = {"format": ".1%"}
    elif y_fmt == "percent_points":
        y_axis["title"] += " (%)"
    color = None
    if measure >= 2 and not _is_time_column(result, 1):
        color = {"field": cols[1], "type": "nominal"}
    if _is_time_column(result, 0):
        spec = {
            "$schema": VEGA_SCHEMA,
            "mark": {"type": "line", "point": True},
            "encoding": {"x": {"field": x, "type": _vega_type(result, 0), "title": _label(x, layer)}, "y": y_axis},
            "data": {"values": values},
        }
        if color:
            spec["encoding"]["color"] = color
        return {"kind": "line", "x": x, "y": y, "spec": spec}
    if result.row_count > 40:
        return {"kind": "table", "reason": "too many categories for a bar chart"}
    if measure >= 2 and _is_time_column(result, 1):
        spec = {
            "$schema": VEGA_SCHEMA,
            "mark": {"type": "line", "point": True},
            "encoding": {
                "x": {"field": cols[1], "type": "temporal"},
                "y": y_axis,
                "color": {"field": x, "type": "nominal"},
            },
            "data": {"values": values},
        }
        return {"kind": "line", "x": cols[1], "y": y, "spec": spec}
    encoding: dict[str, Any] = {
        "y": {"field": x, "type": "nominal", "sort": "-x", "title": _label(x, layer)},
        "x": {**y_axis},
    }
    if color:
        encoding["color"] = color
    spec = {"$schema": VEGA_SCHEMA, "mark": "bar", "encoding": encoding, "data": {"values": values}}
    return {"kind": "bar", "x": x, "y": y, "spec": spec}


def definitions_payload(layer: SemanticLayer, names: list[str]) -> list[dict[str, str]]:
    out = []
    for name in dict.fromkeys(names):
        if name in layer.metrics:
            m = layer.metrics[name]
            out.append({"name": name, "kind": "metric", "label": m.label, "description": m.description, "sql": m.sql})
        elif name in layer.definitions:
            d = layer.definitions[name]
            out.append(
                {"name": name, "kind": "definition", "label": d.label, "description": d.description, "sql": d.sql}
            )
    return out
