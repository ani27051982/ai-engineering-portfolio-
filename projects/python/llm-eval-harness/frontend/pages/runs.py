# Author: Animesh Kumar Dubey

"""Runs and cases: one run's summary, gate and cases, then one case's trials with rule checks and judge."""

from __future__ import annotations

import json

import altair as alt
import streamlit as st

from eval_ui import state, views

st.title("Runs and cases")

runs = state.read_or_stop("runs", None, None, 200)
if not runs:
    st.info("No runs yet. Run a suite with `make eval` or `make eval-db`, then press Refresh data.")
    st.stop()

f1, f2 = st.columns(2)
suites = sorted({r["suite"] for r in runs})
suite = f1.selectbox("Suite", suites, key="runs_suite")
targets = sorted({r["target"] for r in runs if r["suite"] == suite})
target = f2.selectbox("Agent (target)", ["All", *targets], key="runs_target")
shown = [r for r in runs if r["suite"] == suite and (target == "All" or r["target"] == target)]
by_id = {r["run_id"]: r for r in shown}
run_id = st.selectbox("Run", list(by_id), format_func=lambda rid: views.run_label(by_id[rid]), key="run_id")

run = state.read_or_stop("run", run_id)
s, gate = run["summary"], run["gate"]
latency = s.get("latency_ms") or {}

m = st.columns(5)
m[0].metric("Pass rate", views.percent(s.get("pass_rate")), border=True)
m[1].metric("Trials passed", f"{s.get('trials_passed')}/{s.get('trials')}", border=True)
m[2].metric("Judge score", views.score(s.get("mean_judge_score")), border=True)
m[3].metric(
    "Cases pass / flaky / fail",
    f"{s.get('cases_passed', 0)} / {s.get('cases_flaky', 0)} / {s.get('cases_failed', 0)}",
    border=True,
)
m[4].metric(
    "Latency p50 / p95 ms",
    f"{views.plain(latency.get('p50'))} / {views.plain(latency.get('p95'))}",
    border=True,
)
if s.get("trial_errors") or s.get("judge_errors"):
    st.warning(
        f"Not everything was measured: {s.get('trial_errors') or 0} trial(s) without a result, "
        f"{s.get('judge_errors') or 0} that the judge could not grade."
    )
st.caption(
    f"Agent: {run.get('agent_llm') or 'n/a'}. Judge: {run.get('judge') or 'n/a'}. "
    f"{run.get('trials_per_case')} trials per case, seed {run.get('seed')}, transport {run.get('transport')}"
    + (
        f", commit `{views.short_sha(run.get('git_sha'))}` on {run.get('branch')}"
        if run.get("git_sha")
        else ""
    )
    + "."
)

gate_col, tag_col = st.columns([3, 2], gap="large")
with gate_col:
    st.subheader("Regression gate")
    if not gate.get("evaluated"):
        st.info("This run was not gated: it had no baseline.")
    elif gate.get("passed"):
        st.success(f"Passed against {gate.get('baseline_ref')}")
    else:
        st.error(f"Failed against {gate.get('baseline_ref')}")
        for failure in gate.get("failures") or []:
            st.markdown(f"- {failure}")
    if gate.get("metrics"):
        st.dataframe(views.metrics_table(gate["metrics"]), hide_index=True)
with tag_col:
    st.subheader("Pass rate by tag")
    tags = views.by_tag_table(s)
    if tags.empty:
        st.info("No tag figures are stored for this run.")
    else:
        chart = (
            alt.Chart(tags)
            .mark_bar(color="#2563eb")
            .encode(
                x=alt.X(
                    "pass_rate:Q",
                    title="Pass rate",
                    scale=alt.Scale(domain=[0, 1]),
                    axis=alt.Axis(format="%"),
                ),
                y=alt.Y("tag:N", title=None, sort="x"),
                tooltip=["tag", "trials", "passed", alt.Tooltip("pass_rate:Q", format=".1%")],
            )
            .properties(height=max(120, 22 * len(tags)))
        )
        st.altair_chart(chart, width="stretch")

st.subheader("Cases")
statuses = st.pills(
    "Status",
    ["fail", "flaky", "pass"],
    selection_mode="multi",
    default=["fail", "flaky", "pass"],
    key="case_status",
)
cases = [c for c in run["cases"] if c["status"] in (statuses or [])]
table = views.cases_table(cases)
if table.empty:
    st.info("No cases with the selected status.")
    st.stop()
st.dataframe(
    table,
    hide_index=True,
    column_config={
        "pass_rate": st.column_config.ProgressColumn(
            "pass rate", min_value=0.0, max_value=1.0, format="percent"
        ),
        "judge_score": st.column_config.NumberColumn("judge", format="%.2f"),
    },
)

case_id = st.selectbox("Case details", table["case"].tolist(), key="case_id")
detail = state.read_or_stop("case", run_id, case_id)
case, definition = detail["case"], detail.get("definition")

st.markdown(f"### `{case_id}`: {case['status']}{' (critical)' if case['critical'] else ''}")
if definition:
    left, right = st.columns(2)
    with left:
        st.markdown("**Input**")
        st.code(definition["input"]["message"], language=None, wrap_lines=True)
        if definition["input"].get("context"):
            st.json(definition["input"]["context"], expanded=False)
    with right:
        st.markdown("**Rule checks in the suite**")
        st.json(definition.get("checks") or [], expanded=False)
        if definition.get("judge"):
            st.markdown("**Judge rubric**")
            st.write(definition["judge"]["rubric"])
            st.caption(f"Minimum score {definition['judge']['min_score']} of 5")
else:
    st.caption("The suite file for this run is not available to the API, so only results are shown.")

st.markdown("**Rule checks per trial**")
st.dataframe(views.checks_table(detail["trials"]), hide_index=True)
judged = views.judge_table(detail["trials"])
if not judged.empty:
    st.markdown("**Judge verdicts**")
    st.dataframe(judged, hide_index=True)

for trial in detail["trials"]:
    trace = trial["trace"]
    label = "passed" if trial["passed"] else "failed"
    with st.expander(
        f"Trial {trial['trial']}: {label}, {trace.get('latency_ms', 'n/a')} ms, "
        f"{trace.get('total_tokens', 'n/a')} tokens"
    ):
        for failure in trial["failures"]:
            st.markdown(f"- {failure}")
        st.markdown("**Agent output**")
        st.code(trace.get("output") or "(empty)", language=None, wrap_lines=True)
        calls = views.tool_calls(trace)
        if not calls.empty:
            st.markdown("**Tool calls**")
            st.dataframe(calls.assign(args=calls["args"].map(json.dumps)), hide_index=True)
        if trace.get("error"):
            st.error(f"Trace error: {trace['error']}")
