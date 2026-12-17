# Author: Animesh Kumar Dubey

"""Evaluation: the report `graphrag_kb eval` wrote, served by GET /evaluation (KG_EVAL_REPORT)."""

from __future__ import annotations

import altair as alt
import streamlit as st

from kg_ui import state, views

st.title("Evaluation")
report = state.read_or_stop("evaluation")
if report is None:
    st.info(
        "The API has no evaluation report. Run `make eval` in the project folder (it writes "
        "var/eval_report.json, the API's default KG_EVAL_REPORT) and refresh. The container image "
        "builds one at /app/var/eval_report.json."
    )
    st.stop()

graph = report.get("graph", {})
generator = report.get("generator", "")
st.caption(
    f"Labelled questions answered in every mode against the `{report.get('store')}` store with generator "
    f"`{generator}`"
    + (
        " (offline stand-in, so these numbers measure retrieval and routing, not a model)"
        if views.is_stand_in(generator)
        else ""
    )
    + f". Graph: {graph.get('documents')} documents, {graph.get('chunks')} chunks, {graph.get('entities')} entities, "
    f"{graph.get('relations')} relations, {graph.get('communities')} communities. Latencies are from the machine "
    "that ran the evaluation."
)

overall = views.overall_frame(report)
st.subheader("Overall, by mode")
st.dataframe(overall, hide_index=True)
long = views.metrics_long(report)
chart = (
    alt.Chart(long)
    .mark_bar()
    .encode(
        x=alt.X("Mode:N", title=None),
        xOffset="Metric:N",
        y=alt.Y("Value:Q", scale=alt.Scale(domain=[0, 1])),
        color=alt.Color("Metric:N", scale=alt.Scale(scheme="tableau10")),
        tooltip=["Mode", "Metric", alt.Tooltip("Value:Q", format=".3f")],
    )
    .properties(height=260)
)
st.altair_chart(chart, width="stretch")

st.subheader("By question type")
metric = st.radio(
    "Metric", views.METRICS, horizontal=True, key="eval_metric", format_func=lambda m: views.METRIC_LABELS[m]
)
by_type = views.by_type_long(report, metric)
base = alt.Chart(by_type).encode(x=alt.X("Question type:N"), y=alt.Y("Mode:N"))
heat = base.mark_rect().encode(
    color=alt.Color("Value:Q", scale=alt.Scale(domain=[0, 1], scheme="tealblues"), title=views.METRIC_LABELS[metric]),
    tooltip=["Mode", "Question type", "Questions", alt.Tooltip("Value:Q", format=".3f")],
)
text = base.mark_text().encode(text=alt.Text("Value:Q", format=".2f"))
st.altair_chart((heat + text).properties(height=200), width="stretch")
st.caption("Empty cells: the metric does not apply (for example fact recall on unanswerable questions).")

st.subheader("Where auto routed each question type")
st.dataframe(views.routing_frame(report), hide_index=True)

st.subheader("Questions")
cols = st.columns([1, 1, 1])
mode = cols[0].selectbox("Mode", list(report.get("overall", {})), index=None, placeholder="All modes", key="eval_mode")
types = sorted({q.get("type") for q in report.get("questions", [])})
qtype = cols[1].selectbox("Type", types, index=None, placeholder="All types", key="eval_type")
misses = cols[2].toggle("Misses only", key="eval_misses", help="Wrong refusal decision, or facts or evidence missed.")
questions = views.questions_frame(report, mode, qtype, misses)
st.caption(f"{len(questions)} of {len(report.get('questions', []))} answers")
st.dataframe(questions, hide_index=True)
