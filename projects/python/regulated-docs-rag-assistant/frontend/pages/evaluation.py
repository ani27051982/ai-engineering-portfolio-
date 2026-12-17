# Evaluation page: runs the golden set through the API (good or degraded configuration) and
# shows the retrieval ablation, the answer and refusal metrics and every question's outcome.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from rag_ui import state, views

st.title("Evaluation")
st.caption("Golden set of 79 questions: retrieval ablation, citations, hallucination and refusals.")

c1, c2 = st.columns([2, 1])
config = c1.radio("Configuration", ["good", "degraded"], horizontal=True, key="eval_config")
if c2.button("Run evaluation", type="primary"):
    st.session_state["report"] = state.read_or_stop(state.client().run_eval, config)

report = st.session_state.get("report")
if not report:
    st.info("Press Run evaluation. It takes a few seconds and writes nothing to the audit log.")
    st.stop()

cfg = report["config"]
st.caption(
    f"{cfg['name']}: answers with {cfg['answer_mode']}, generator {cfg['generator']}, citation check "
    f"{'on' if cfg['citation_check'] else 'off'}, {cfg['items']} items"
)

st.subheader("Retrieval (answerable questions)")
st.dataframe(views.retrieval_table(report), hide_index=True, width="stretch")
st.caption(f"Best recall@5: {views.best_mode(report)}.")

st.subheader("Answers and refusals")
cols = st.columns(4)
for i, (key, label) in enumerate(views.ANSWER_METRICS):
    cols[i % 4].metric(label, f"{report['answers'][key]:.3f}", border=True)
st.caption(f"latency p50 {report['latency_ms']['p50']:.1f} ms, p95 {report['latency_ms']['p95']:.1f} ms")

st.subheader("Per question")
counts = views.outcome_counts(report)
pick = st.selectbox(
    "Outcome", ["all", *counts], key="outcome", format_func=lambda o: o if o == "all" else f"{o} ({counts[o]})"
)
st.dataframe(views.outcome_rows(report, None if pick == "all" else pick), hide_index=True, width="stretch")
