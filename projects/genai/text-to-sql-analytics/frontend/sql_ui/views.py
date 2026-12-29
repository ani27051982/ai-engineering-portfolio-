# Author: Animesh Kumar Dubey

"""Pure helpers that turn API bodies into tables, labels and chart specs (no Streamlit calls, so unit-testable)."""

from __future__ import annotations

from typing import Any

import pandas as pd

STATUS_LABELS = {
    "answered": ("Answered", "green"),
    "empty": ("No rows", "orange"),
    "refused": ("Cannot answer", "gray"),
    "blocked": ("Blocked by the SQL guard", "red"),
    "error": ("Error", "red"),
}


def pct(value: float | None, digits: int = 1) -> str:
    return "n/a" if value is None else f"{value * 100:.{digits}f}%"


def status_label(status: str) -> tuple[str, str]:
    """(text, colour) for st.badge."""
    return STATUS_LABELS.get(status, (status, "gray"))


def generator_label(body: dict[str, Any]) -> str:
    name = str(body.get("generator") or "unknown")
    return f"{name} (offline stand-in, not a language model)" if body.get("is_stand_in") else name


def components_frame(ready: dict[str, Any]) -> pd.DataFrame:
    checks = ready.get("checks") or {}
    index = ready.get("index") or {}
    rows = [
        ("Warehouse", str(ready.get("warehouse_backend", "")), checks.get("warehouse")),
        ("SQL generator", generator_label(ready), None),
        ("Embeddings", str(ready.get("embedder", "")), None),
        (
            "Schema index",
            f"{index.get('backend', '')}, {sum((index.get('documents') or {}).values())} documents",
            checks.get("index"),
        ),
        ("Application store", str(ready.get("store", "")), checks.get("store")),
        ("Cache", "redis or memory (fails open)", checks.get("cache")),
        ("Events", str(ready.get("events", "")), None),
        ("Authentication", str(ready.get("auth", "")), None),
    ]
    return pd.DataFrame(
        [{"Component": c, "Backend": b, "Healthy": "" if ok is None else ("yes" if ok else "no")} for c, b, ok in rows]
    )


def row_counts_frame(schema: dict[str, Any]) -> pd.DataFrame:
    counts = (schema.get("warehouse") or {}).get("row_counts") or {}
    return (
        pd.DataFrame([{"Table": t, "Rows": int(n)} for t, n in counts.items()]).sort_values(
            "Rows", ascending=False, ignore_index=True
        )
        if counts
        else pd.DataFrame(columns=["Table", "Rows"])
    )


def result_frame(body: dict[str, Any]) -> pd.DataFrame:
    columns = list(body.get("columns") or [])
    return pd.DataFrame(body.get("rows") or [], columns=columns)


def chart_spec(body: dict[str, Any]) -> dict[str, Any] | None:
    """The Vega-Lite spec the API suggested, or None for a number or a table."""
    chart = body.get("chart") or {}
    if chart.get("kind") in {"bar", "line"} and isinstance(chart.get("spec"), dict):
        spec = dict(chart["spec"])
        spec.pop("$schema", None)  # st.vega_lite_chart pins its own Vega-Lite version
        return spec
    return None


def number_value(body: dict[str, Any]) -> str | None:
    chart = body.get("chart") or {}
    if chart.get("kind") != "number" or not body.get("rows"):
        return None
    value = body["rows"][0][0]
    if chart.get("format") == "currency" and isinstance(value, int | float):
        return f"{value:,.2f}"
    if chart.get("format") == "percent" and isinstance(value, int | float):
        return f"{value * 100:.2f}%"
    if chart.get("format") == "percent_points" and isinstance(value, int | float):
        return f"{value:.2f}".rstrip("0").rstrip(".") + "%"
    if isinstance(value, float):
        return f"{value:,.2f}"
    return f"{value:,}" if isinstance(value, int) else str(value)


def definitions_frame(definitions: list[dict[str, Any]]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"Term": d.get("label"), "Kind": d.get("kind"), "Meaning": d.get("description"), "SQL": d.get("sql")}
            for d in definitions
        ],
        columns=["Term", "Kind", "Meaning", "SQL"],
    )


def attempts_frame(body: dict[str, Any]) -> pd.DataFrame:
    rows = []
    for i, a in enumerate(body.get("attempts") or [], start=1):
        rows.append(
            {
                "Attempt": i,
                "Outcome": a.get("outcome"),
                "Guard rules": ", ".join(a.get("guard_rules") or []),
                "Problem": a.get("problem") or "",
            }
        )
    return pd.DataFrame(rows, columns=["Attempt", "Outcome", "Guard rules", "Problem"])


def timings_text(body: dict[str, Any]) -> str:
    t = body.get("timings_ms") or {}
    parts = [f"{k} {v:.0f} ms" for k, v in t.items() if isinstance(v, int | float)]
    extra = []
    if body.get("cache_hit"):
        extra.append("result cache hit")
    if body.get("plan_cost") is not None:
        extra.append(f"plan estimate {body['plan_cost']:,.0f}")
    return ", ".join(parts + extra)


def tables_frame(schema: dict[str, Any]) -> pd.DataFrame:
    counts = (schema.get("warehouse") or {}).get("row_counts") or {}
    return pd.DataFrame(
        [
            {
                "Table": t["name"],
                "Alias": t.get("alias"),
                "Rows": counts.get(t["name"]),
                "Grain": t.get("grain"),
                "Region scoped": "yes" if t.get("tenant_scoped") else "no",
                "Description": t.get("description"),
            }
            for t in schema.get("tables") or []
        ]
    )


def columns_frame(table: dict[str, Any], values: dict[str, list[str]]) -> pd.DataFrame:
    rows = []
    for c in table.get("columns") or []:
        known = values.get(f"{table['name']}.{c['name']}") or []
        sample = ", ".join(known[:8]) + (" ..." if len(known) > 8 else "")
        rows.append({"Column": c["name"], "Type": c.get("type"), "Description": c.get("description"), "Values": sample})
    return pd.DataFrame(rows, columns=["Column", "Type", "Description", "Values"])


def metrics_frame(schema: dict[str, Any]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "Metric": m.get("label"),
                "Name": m["name"],
                "Format": m.get("format"),
                "Meaning": m.get("description"),
                "SQL": m.get("sql"),
                "Also called": ", ".join(m.get("synonyms") or []),
            }
            for m in schema.get("metrics") or []
        ]
    )


def relationships_frame(schema: dict[str, Any]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"From": r["left"], "To": r["right"], "Join": r.get("kind"), "On": r.get("on")}
            for r in schema.get("relationships") or []
        ],
        columns=["From", "To", "Join", "On"],
    )


def history_frame(items: list[dict[str, Any]]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "When": i.get("occurred_at"),
                "Question": i.get("question"),
                "Status": i.get("status"),
                "Rows": i.get("row_count"),
                "Repairs": i.get("repairs"),
                "Region": i.get("tenant") or "all",
                "Latency (ms)": round(float(i.get("latency_ms") or 0), 1),
                "Cache": "hit" if i.get("cache_hit") else "",
            }
            for i in items
        ],
        columns=["When", "Question", "Status", "Rows", "Repairs", "Region", "Latency (ms)", "Cache"],
    )


def status_counts(items: list[dict[str, Any]]) -> pd.DataFrame:
    counts: dict[str, int] = {}
    for i in items:
        counts[i.get("status", "?")] = counts.get(i.get("status", "?"), 0) + 1
    return pd.DataFrame(
        [{"Status": k, "Questions": v} for k, v in sorted(counts.items())], columns=["Status", "Questions"]
    )


def eval_summary_frame(report: dict[str, Any]) -> pd.DataFrame:
    s, h = report.get("summary") or {}, report.get("holdout") or {}
    rows = [
        ("Execution accuracy", "execution_accuracy", True),
        ("Table exact match", "table_match", True),
        ("Valid SQL rate", "valid_sql_rate", True),
        ("Refusal accuracy", "refusal_accuracy", True),
        ("Schema retrieval table recall", "retrieval_table_recall", True),
        ("False refusals", "false_refusals", False),
        ("Repairs", "repairs_total", False),
        ("Latency p50 (ms)", "latency_ms_p50", False),
        ("Latency p95 (ms)", "latency_ms_p95", False),
    ]

    def fmt(d: dict[str, Any], key: str, rate: bool) -> str:
        if key not in d:
            return "n/a"
        return pct(d[key]) if rate else str(d[key])

    return pd.DataFrame(
        [
            {"Metric": label, "Labelled set": fmt(s, key, rate), "Held-out paraphrases": fmt(h, key, rate)}
            for label, key, rate in rows
        ]
    )


def gates_frame(report: dict[str, Any]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "Gate": name,
                "Value": g.get("value"),
                "Minimum": g.get("min"),
                "Passed": "yes" if g.get("passed") else "no",
            }
            for name, g in (report.get("gates") or {}).items()
        ],
        columns=["Gate", "Value", "Minimum", "Passed"],
    )


def difficulty_frame(report: dict[str, Any]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"Difficulty": k, "Questions": v["n"], "Correct": v["correct"], "Accuracy": v["accuracy"]}
            for k, v in (report.get("by_difficulty") or {}).items()
        ],
        columns=["Difficulty", "Questions", "Correct", "Accuracy"],
    )


def results_frame(results: list[dict[str, Any]]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "Id": r["qid"],
                "Difficulty": r.get("difficulty"),
                "Question": r.get("question"),
                "Status": r.get("status"),
                "Correct": "yes" if r.get("correct") else "no",
                "Table match": "yes" if r.get("table_match") else "no",
                "Repairs": r.get("repairs"),
                "Latency (ms)": r.get("latency_ms"),
            }
            for r in results
        ],
        columns=["Id", "Difficulty", "Question", "Status", "Correct", "Table match", "Repairs", "Latency (ms)"],
    )
