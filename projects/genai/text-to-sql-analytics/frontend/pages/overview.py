# Author: Animesh Kumar Dubey

"""Overview: readiness, which components are stand-ins, the warehouse and the latest evaluation."""

from __future__ import annotations

import altair as alt
import streamlit as st

from sql_ui import state, views
from sql_ui.client import ApiError

st.title("SQL Analyst")
st.caption(
    "Ask questions about a synthetic retail star schema in plain English. The agent retrieves the relevant "
    "schema, writes SQL, checks it with a SQL guard (read-only, allowlisted tables, row limit, per-region "
    "filter, cost check) and runs it on a read-only connection."
)

ready = state.read_or_stop("ready")
if ready.get("ready"):
    st.success(f"The API is ready (data version {ready.get('data_version')}).")
else:
    down = ", ".join(k for k, v in (ready.get("checks") or {}).items() if not v)
    st.error(f"The API is up but not ready: {down or 'unknown'} unavailable, so questions will fail.")

if ready.get("is_stand_in"):
    st.info(
        f"The SQL generator is the offline stand-in (`{ready.get('generator')}`): a deterministic rule planner, not "
        "a language model. Set OPENAI_API_KEY or ANTHROPIC_API_KEY on the API to generate SQL with a model.",
        icon=":material/science:",
    )

schema = state.read_or_stop("schema")
try:
    report = state.read("evaluation")
except ApiError:
    report = None

counts = (schema.get("warehouse") or {}).get("row_counts") or {}
cols = st.columns(4)
cols[0].metric("Orders", f"{counts.get('orders', 0):,}", help="Rows in the orders fact table")
cols[1].metric("Order lines", f"{counts.get('order_items', 0):,}")
cols[2].metric("Metrics defined", len(schema.get("metrics") or []), help="Governed metrics in the semantic layer")
if report:
    cols[3].metric(
        "Execution accuracy",
        views.pct((report.get("summary") or {}).get("execution_accuracy")),
        help=f"Labelled set, generator {report.get('generator')}. The held-out paraphrase set is on the "
        "Evaluation page.",
    )
else:
    cols[3].metric("Execution accuracy", "n/a", help="The API has no evaluation report yet.")

left, right = st.columns([3, 2])
with left:
    st.subheader("Components")
    st.dataframe(views.components_frame(ready), hide_index=True)
with right:
    st.subheader("Warehouse tables")
    frame = views.row_counts_frame(schema)
    if frame.empty:
        st.info("The warehouse reports no tables: run `python -m sqlagent load-warehouse`.")
    else:
        chart = (
            alt.Chart(frame)
            .mark_bar(color="#2563eb")
            .encode(
                x=alt.X("Rows:Q", scale=alt.Scale(type="log"), title="Rows (log scale)"),
                y=alt.Y("Table:N", sort="-x", title=None),
                tooltip=["Table", alt.Tooltip("Rows:Q", format=",")],
            )
        )
        st.altair_chart(chart, width="stretch")
