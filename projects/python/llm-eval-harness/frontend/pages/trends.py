# Author: Animesh Kumar Dubey

"""Trends: pass rate and judge score over time per agent, and each case's pass rate across recent runs."""

from __future__ import annotations

import altair as alt
import streamlit as st

from eval_ui import state, views

st.title("Trends")

suites = state.read_or_stop("suites")
names = [s["name"] for s in suites if s["runs"]]
if not names:
    st.info("No runs yet, so there is no trend to draw. Run a suite a few times, then press Refresh data.")
    st.stop()

c1, c2 = st.columns([2, 1])
suite = c1.selectbox("Suite", names, key="trend_suite")
last = c2.number_input("Runs to show", min_value=2, max_value=500, value=50, step=10, key="trend_last")

trend = views.trend_frame(state.read_or_stop("trend", suite, None, int(last))["points"])
targets = sorted(trend["target"].unique())
picked = st.multiselect("Agents (targets)", targets, default=targets, key="trend_targets")
trend = trend[trend["target"].isin(picked)]
if trend.empty:
    st.info("Pick at least one agent.")
    st.stop()

palette = ["#2563eb", "#f59e0b", "#10b981", "#ef4444", "#8b5cf6", "#0ea5e9"]
color = alt.Color(
    "target:N",
    title="Agent",
    scale=alt.Scale(domain=targets, range=palette[: max(1, len(targets))]),
    legend=alt.Legend(orient="bottom"),
)
tooltip = [
    "run_id",
    "target",
    alt.Tooltip("completed_at:T", format="%Y-%m-%d %H:%M"),
    alt.Tooltip("pass_rate:Q", format=".1%"),
    alt.Tooltip("mean_judge_score:Q", format=".2f"),
    "gate",
]
base = alt.Chart(trend).encode(x=alt.X("completed_at:T", title="Completed"), color=color, tooltip=tooltip)

st.subheader("Pass rate per agent")
st.altair_chart(
    (
        base.mark_line(point=False).encode(
            y=alt.Y(
                "pass_rate:Q",
                title="Trial pass rate",
                scale=alt.Scale(domain=[0, 1]),
                axis=alt.Axis(format="%"),
            )
        )
        + base.mark_point(filled=True, size=70).encode(
            y="pass_rate:Q",
            shape=alt.Shape(
                "gate:N",
                title="Gate",
                scale=alt.Scale(
                    domain=["pass", "FAIL", "not evaluated"], range=["circle", "cross", "square"]
                ),
            ),
        )
    ).properties(height=280),
    width="stretch",
)

judged = trend.dropna(subset=["mean_judge_score"])
if not judged.empty:
    st.subheader("Mean judge score per agent")
    st.altair_chart(
        alt.Chart(judged)
        .mark_line(point=True)
        .encode(
            x=alt.X("completed_at:T", title="Completed"),
            y=alt.Y("mean_judge_score:Q", title="Judge score (1 to 5)", scale=alt.Scale(domain=[1, 5])),
            color=color,
            tooltip=tooltip,
        )
        .properties(height=220),
        width="stretch",
    )

st.subheader("Per-case pass rate")
c3, c4 = st.columns([2, 1])
case_target = c3.selectbox("Agent", ["All agents", *targets], key="case_trend_target")
case_last = c4.slider("Last runs", min_value=2, max_value=20, value=10, key="case_trend_last")
cases = views.case_trend_frame(
    state.read_or_stop(
        "case_trend", suite, None if case_target == "All agents" else case_target, int(case_last)
    )
)
if cases.empty:
    st.info("No case results for this agent.")
    st.stop()
unstable = views.unstable_cases(cases)
only_changed = st.toggle(
    f"Only cases whose pass rate changed ({len(unstable)})", value=bool(unstable), key="case_trend_changed"
)
if only_changed:
    cases = cases[cases["case_id"].isin(unstable)]
if cases.empty:
    st.success("Every case had the same pass rate in each of these runs.")
    st.stop()
st.altair_chart(
    alt.Chart(cases)
    .mark_rect()
    .encode(
        x=alt.X("run:O", title="Run (oldest first)", sort=None),
        y=alt.Y("case:N", title=None, sort=None),
        color=alt.Color(
            "pass_rate:Q", title="Pass rate", scale=alt.Scale(domain=[0, 1], range=["#ef4444", "#2563eb"])
        ),
        tooltip=["case_id", "run_id", alt.Tooltip("pass_rate:Q", format=".0%"), "status"],
    )
    .properties(height=max(160, 22 * cases["case"].nunique())),
    width="stretch",
)
