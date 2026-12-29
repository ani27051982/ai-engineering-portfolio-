# Author: Animesh Kumar Dubey

"""Overview: the latest run of every agent (suite and target) with its gate verdict, and recent runs."""

from __future__ import annotations

import streamlit as st

from eval_ui import state, views

st.title("Eval overview")
st.caption("Latest run of each agent under test, its regression gate verdict, and the most recent runs.")

NEWEST = 200  # runs read for this page
runs = state.read_or_stop("runs", None, None, NEWEST)
if not runs:
    st.info(
        "No runs in the history yet. Run a suite with `make eval` (report files) or `make eval-db` "
        "(Postgres), then press Refresh data."
    )
    st.stop()

latest = views.latest_per_agent(runs)
failing = [r for r in latest if r["gate"].get("evaluated") and not r["gate"].get("passed")]
c1, c2, c3, c4 = st.columns(4)
total = len(runs)
if total == NEWEST:  # there may be more: the suites carry the count of the whole history
    total = max(total, sum(s["runs"] for s in state.read_or_stop("suites")))
c1.metric("Runs", total, border=True)
c2.metric("Suites", len({r["suite"] for r in runs}), border=True)
c3.metric("Agents", len(latest), border=True)
c4.metric("Failing gates (latest)", len(failing), border=True)
if total > len(runs):
    st.caption(f"Suites, agents and gates are those of the newest {len(runs)} runs.")

st.subheader("Latest run per agent")
for run in latest:
    s, gate = run["summary"], run["gate"]
    with st.container(border=True):
        head, verdict = st.columns([3, 2])
        head.markdown(
            f"**{run['suite']}** on **{run['target']}**  \n`{run['run_id']}`, {run['completed_at']}"
        )
        if not gate.get("evaluated"):
            verdict.info("Gate not evaluated (no baseline)")
        elif gate.get("passed"):
            verdict.success("Gate passed")
        else:
            verdict.error(f"Gate failed: {len(gate.get('failures') or [])} reason(s)")
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Pass rate", views.percent(s.get("pass_rate")))
        m2.metric("Judge score", views.score(s.get("mean_judge_score")))
        m3.metric("Cases failed / flaky", f"{s.get('cases_failed', 0)} / {s.get('cases_flaky', 0)}")
        m4.metric("Critical not passing", len(s.get("critical_not_passing") or []))
        if gate.get("evaluated") and not gate.get("passed"):
            for failure in gate.get("failures") or []:
                st.markdown(f"- {failure}")
        if gate.get("baseline_ref"):
            st.caption(f"Compared with {gate['baseline_ref']}")

st.subheader("Recent runs")
st.dataframe(
    views.runs_table(runs[:25]),
    hide_index=True,
    column_config={
        "completed_at": st.column_config.DatetimeColumn("completed", format="YYYY-MM-DD HH:mm"),
        "pass_rate": st.column_config.ProgressColumn(
            "pass rate", min_value=0.0, max_value=1.0, format="percent"
        ),
        "judge_score": st.column_config.NumberColumn("judge", format="%.2f"),
    },
)
