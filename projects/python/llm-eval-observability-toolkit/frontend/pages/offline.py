# Offline run comparison: the stored offline runs, the gate verdict between a baseline and a
# candidate, the pass rate per route side by side and the candidate's failing items.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pandas as pd
import streamlit as st

from obs_ui import state, views

st.title("Offline run comparison")
runs = state.read_or_stop("runs")
if not runs:
    st.info("No offline runs stored. Run `python -m llmobs evals run --variant pro --collector URL`.")
    st.stop()
st.dataframe(views.runs_frame(runs), hide_index=True, width="stretch")

ids = [r["run_id"] for r in runs]
left, right = st.columns(2)
baseline = left.selectbox(
    "Baseline", ids, index=ids.index("offline-pro") if "offline-pro" in ids else 0, key="baseline"
)
candidate = right.selectbox("Candidate", ids, index=0 if ids[0] != baseline else min(1, len(ids) - 1), key="candidate")
verdict = state.read_or_stop("compare", baseline, candidate)
if verdict["passed"]:
    st.success(f"Gate PASS: {views.plain(candidate)} does not regress against {views.plain(baseline)}")
else:
    st.error(f"Gate FAIL: {', '.join(verdict['failures'])}")
st.dataframe(views.checks_frame(verdict), hide_index=True, width="stretch")

base_report, cand_report = state.read_or_stop("run", baseline), state.read_or_stop("run", candidate)
routes = sorted(set(base_report["by_route"]) | set(cand_report["by_route"]))
st.subheader("Pass rate per route")
st.dataframe(
    pd.DataFrame(
        [
            {
                "route": r,
                baseline: base_report["by_route"].get(r, {}).get("pass_rate"),
                candidate: cand_report["by_route"].get(r, {}).get("pass_rate"),
            }
            for r in routes
        ]
    ),
    hide_index=True,
    width="stretch",
)
st.subheader(f"Failing items of {views.plain(candidate)}")
st.dataframe(views.failed_items_frame(cand_report), hide_index=True, width="stretch")
