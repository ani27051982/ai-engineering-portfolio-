# Trace explorer: filter recent traces, open one as a waterfall of its span tree, and see the
# evaluator results attached to its spans.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from obs_ui import state, views

st.title("Trace explorer")
a, b, c, d = st.columns(4)
route = a.selectbox("Route", ["", "support.answer", "extract.invoice", "rag.answer"], key="route")
status = b.selectbox("Status", ["", "OK", "ERROR"], key="status")
min_latency = c.number_input("Min latency (ms)", min_value=0, value=0, step=500, key="min_latency")
limit = d.number_input("Show", min_value=5, max_value=500, value=50, step=5, key="limit")

traces = state.read_or_stop(
    "traces", route=route or None, status=status or None, min_latency_ms=min_latency or None, limit=int(limit)
)
if not traces:
    st.info("No trace matches these filters.")
    st.stop()
st.dataframe(views.traces_frame(traces), hide_index=True, width="stretch")

trace_id = st.selectbox("Open trace", [t["trace_id"] for t in traces], key="trace_id")
trace = state.read_or_stop("trace", trace_id)
st.subheader(f"Trace {trace_id}")
s1, s2, s3 = st.columns(3)
s1.metric("Duration", f"{trace['duration_ms']:.0f} ms")
s2.metric("Status", trace["status"])
s3.metric("Cost", f"${trace['cost_usd']:.6f}" if trace["cost_usd"] is not None else "unpriced")
st.altair_chart(views.waterfall_chart(trace), width="stretch")

st.subheader("Evaluator results")
evals = views.evals_frame(trace)
if evals.empty:
    st.caption("No evaluator results: the trace was not sampled for online evaluation, or its call failed.")
else:
    st.dataframe(evals, hide_index=True, width="stretch")

with st.expander("Span attributes"):
    for span in trace["spans"]:
        # Plain text: names come from ingested spans, and markdown would load a picture they link to.
        st.text(f"{span['name']} ({span['kind']}, {span['duration_ms']} ms, {span['status']})")
        st.json(span["attributes"], expanded=False)
