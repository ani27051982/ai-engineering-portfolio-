# Overview: requests, error rate, p95 latency, cost and evaluator pass rates per model or route
# for a window ending at the newest span (or a chosen time).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from obs_ui import state, views

st.title("Overview")
left, middle, right = st.columns(3)
window = left.selectbox("Window", ["5m", "1h", "1d"], index=2, key="window")
group_by = middle.selectbox("Group by", ["model", "route"], key="group_by")
end = right.text_input("Window end (ISO time, empty = newest span)", key="end")

summary = state.read_or_stop("summary", window, group_by, end or None)
if not summary["groups"]:
    st.info("No llm spans in this window yet. Send traces to POST /v1/traces or run `make serve-demo`.")
    st.stop()

st.caption(f"{summary['start']} to {summary['end']}")
t = views.totals(summary)
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Requests", t["requests"])
c2.metric("Error rate", f"{t['error_rate']:.2%}")
c3.metric("Worst p95", f"{t['worst_p95_ms']:.0f} ms" if t["worst_p95_ms"] is not None else "n/a")
c4.metric("Cost", f"${t['cost_usd']:.4f}" if t["cost_usd"] is not None else "unpriced")
c5.metric("Eval pass rate", f"{t['eval_pass_rate']:.1%}" if t["eval_pass_rate"] is not None else "n/a")
if t["unpriced_requests"]:
    st.warning(f"{t['unpriced_requests']} request(s) of models without a price are not in the cost.")

st.subheader(f"Per {group_by}")
st.dataframe(views.summary_frame(summary), hide_index=True, width="stretch")
st.altair_chart(views.p95_chart(summary), width="stretch")

st.subheader("Evaluator pass rates")
st.dataframe(views.eval_matrix(summary), hide_index=True, width="stretch")
