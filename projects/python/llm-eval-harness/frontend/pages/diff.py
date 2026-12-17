# Author: Animesh Kumar Dubey

"""Regression diff: gate one run against another of the same suite, case by case."""

from __future__ import annotations

import streamlit as st

from eval_ui import state, views

st.title("Regression diff")
st.caption("The same comparison the CI gate makes (`evalh compare`), between any two runs of a suite.")

runs = state.read_or_stop("runs", None, None, 200)
suites = sorted({r["suite"] for r in runs})
if not suites:
    st.info("No runs yet. Run a suite twice (for example `make eval` and `make eval-regressed`).")
    st.stop()

suite = st.selectbox("Suite", suites, key="diff_suite")
of_suite = {r["run_id"]: r for r in runs if r["suite"] == suite}
ids = list(of_suite)  # newest first
if len(ids) < 2:
    st.info("This suite has one run; a diff needs two.")
    st.stop()

c1, c2 = st.columns(2)
base = c1.selectbox(
    "Base (baseline)", ids, index=1, format_func=lambda r: views.run_label(of_suite[r]), key="diff_base"
)
head = c2.selectbox(
    "Head (candidate)", ids, index=0, format_func=lambda r: views.run_label(of_suite[r]), key="diff_head"
)
t1, t2 = st.columns(2)
max_pr = t1.number_input(
    "Allowed pass-rate drop",
    min_value=0.0,
    max_value=1.0,
    value=0.05,
    step=0.01,
    format="%.2f",
    key="diff_max_pr",
)
max_judge = t2.number_input(
    "Allowed judge-score drop",
    min_value=0.0,
    max_value=4.0,
    value=0.25,
    step=0.05,
    format="%.2f",
    key="diff_max_judge",
)

diff = state.read_or_stop("diff", base, head, float(max_pr), float(max_judge))
if diff["passed"]:
    st.success(f"Gate passes: `{head}` does not regress against `{base}`.")
else:
    st.error(f"Gate fails: `{head}` regresses against `{base}`.")
    for failure in diff["failures"]:
        st.markdown(f"- {failure}")
for note in diff["notes"]:
    st.warning(note)

st.subheader("Gate metrics")
st.dataframe(views.metrics_table(diff["metrics"]), hide_index=True)

st.subheader("Cases")
changed_only = st.toggle("Only changed cases", value=True, key="diff_changed")
table = views.diff_table(diff["rows"], changed_only=changed_only)
counts = {
    v: sum(1 for r in diff["rows"] if r["verdict"] == v)
    for v in ("REGRESSED (critical)", "regressed", "improved", "new case", "removed")
}
st.caption(", ".join(f"{n} {v}" for v, n in counts.items() if n) or "No case changed.")
if table.empty:
    st.info("No case changed between these runs.")
else:
    st.dataframe(
        table,
        hide_index=True,
        column_config={"delta": st.column_config.NumberColumn("delta", format="%+.2f")},
    )
