# Author: Animesh Kumar Dubey

"""Overview: what serves production now, what is being tested, and whether it may be promoted."""

from __future__ import annotations

import altair as alt
import streamlit as st

from release_ui import state, views
from release_ui.client import ApiError

st.title("Release overview")
st.caption("Router state, live traffic split and promotion gates for the current comparison window.")
state.show_flash()

try:
    health = state.read("health")
except ApiError as exc:
    state.show_error(exc)
    st.stop()

if health.get("status") != "ok":
    st.warning(
        "The gateway is up but has no production model. Register one with `make train` "
        "(or the seed job) and refresh."
    )

mode = health.get("mode", "off")
c1, c2, c3, c4 = st.columns(4)
c1.metric("Production", health.get("production_version") or "none", border=True)
c2.metric("Candidate", health.get("candidate_version") or "none", border=True)
c3.metric("Mode", mode, border=True)
c4.metric(
    "Canary target", f"{health.get('canary_percent', 0):g}%" if mode == "canary" else "n/a", border=True
)
st.caption(views.MODE_HELP.get(mode, ""))

state.require_token()

try:
    report = state.read("compare")
except ApiError as exc:
    state.show_error(exc)
    st.stop()

gates = report.get("promotion_gates") or {}
left, right = st.columns([3, 2], gap="large")
with left:
    st.subheader("Live traffic split")
    split = views.traffic_split(report)
    total = int(split["served"].sum()) if not split.empty else 0
    if total == 0:
        st.info(
            "No requests in this comparison window yet. Send traffic to `/predict` "
            "(for example `make traffic`) and refresh."
        )
    else:
        chart = (
            alt.Chart(split)
            .mark_bar()
            .encode(
                x=alt.X("served:Q", title="Requests answered"),
                y=alt.Y("version:N", title=None, sort="-x"),
                color=alt.Color(
                    "role:N",
                    scale=alt.Scale(domain=["production", "candidate"], range=["#2563eb", "#f59e0b"]),
                    legend=alt.Legend(title="Role", orient="bottom"),
                ),
                tooltip=["version", "role", "served", alt.Tooltip("share:Q", format=".1%")],
            )
            .properties(height=140)
        )
        st.altair_chart(chart, width="stretch")
        st.caption(
            f"{total} requests answered in window `{report.get('window_id') or 'n/a'}` "
            f"({report.get('log_backend')} log)."
        )

with right:
    st.subheader("Promotion gates")
    if gates.get("passed"):
        st.success("All gates pass: the candidate can be promoted.")
    elif report.get("candidate_version"):
        st.error("Promotion blocked: " + ", ".join(views.failing_gates(gates)))
    else:
        st.info("No candidate configured. Pick one on the Canary and shadow page.")
    m1, m2, m3 = st.columns(3)
    m1.metric("Paired samples", report.get("paired_samples", 0))
    m2.metric("Agreement", views.percent(report.get("agreement_rate")))
    m3.metric("Mean prob. delta", views.number(report.get("mean_probability_delta"), 4))

st.subheader("Per version")
table = views.comparison_table(report)
if table.empty:
    st.info("No versions in the report yet.")
else:
    st.dataframe(
        table,
        hide_index=True,
        column_config={
            "error_rate": st.column_config.NumberColumn("error rate", format="percent"),
            "latency_p50_ms": st.column_config.NumberColumn("p50 ms", format="%.3f"),
            "latency_p95_ms": st.column_config.NumberColumn("p95 ms", format="%.3f"),
        },
    )
