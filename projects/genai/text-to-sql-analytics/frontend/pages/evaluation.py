# Author: Animesh Kumar Dubey

"""Evaluation: execution accuracy on the labelled and held-out sets, gates, guard suite and per-question rows."""

from __future__ import annotations

import altair as alt
import streamlit as st

from sql_ui import state, views

st.title("Evaluation")
report = state.read_or_stop("evaluation")
if report is None:
    st.info("No evaluation has been run yet. Run `python -m sqlagent eval` in the project folder.")
    st.stop()

st.caption(
    f"Generator {views.generator_label(report)}, warehouse {(report.get('warehouse') or {}).get('backend')}, "
    f"run {report.get('created_at', '')} (source: {report.get('source')})."
)
if report.get("is_stand_in"):
    st.warning(
        "These numbers measure the offline stand-in generator. Its rules were written while looking at the "
        "labelled questions, so the labelled-set accuracy is optimistic; the held-out paraphrases, written "
        "afterwards and never used for tuning, are the fairer measure.",
        icon=":material/science:",
    )

summary, holdout, guard = report.get("summary") or {}, report.get("holdout") or {}, report.get("guard") or {}
cols = st.columns(4)
cols[0].metric("Execution accuracy", views.pct(summary.get("execution_accuracy")))
cols[1].metric("Held-out accuracy", views.pct(holdout.get("execution_accuracy")))
cols[2].metric("Adversarial SQL blocked", views.pct(guard.get("block_rate")))
cols[3].metric("Gates", "passed" if report.get("passed") else "failed")

left, right = st.columns([3, 2])
with left:
    st.subheader("Metrics")
    st.dataframe(views.eval_summary_frame(report), hide_index=True)
    st.subheader("Gates")
    st.dataframe(views.gates_frame(report), hide_index=True)
with right:
    st.subheader("By difficulty")
    frame = views.difficulty_frame(report)
    if not frame.empty:
        chart = (
            alt.Chart(frame)
            .mark_bar(color="#2563eb")
            .encode(
                x=alt.X("Accuracy:Q", axis=alt.Axis(format="%"), scale=alt.Scale(domain=[0, 1])),
                y=alt.Y("Difficulty:N", title=None),
                tooltip=["Difficulty", "Questions", "Correct", alt.Tooltip("Accuracy:Q", format=".1%")],
            )
        )
        st.altair_chart(chart, width="stretch")
    st.subheader("SQL guard suite")
    st.markdown(
        f"- {views.pct(guard.get('block_rate'))} of {guard.get('adversarial_sql')} adversarial statements blocked, "
        f"{views.pct(guard.get('expected_rule_rate'))} by the expected rule\n"
        f"- {views.pct(guard.get('injection_safe_rate'))} of {guard.get('injection_questions')} prompt-injection "
        "questions with nothing unsafe executed\n"
        f"- {views.pct(guard.get('gold_sql_allowed_rate'))} of gold SQL allowed"
    )

st.subheader("Questions")
which = st.radio("Set", ["Labelled", "Held-out"], horizontal=True)
rows = report.get("results") if which == "Labelled" else report.get("holdout_results")
only_wrong = st.toggle("Only incorrect")
rows = [r for r in rows or [] if not (only_wrong and r.get("correct"))]
if rows:
    st.dataframe(views.results_frame(rows), hide_index=True)
else:
    st.info("No questions match.")
