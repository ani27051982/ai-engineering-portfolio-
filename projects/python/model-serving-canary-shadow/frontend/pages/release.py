# Author: Animesh Kumar Dubey

"""Canary and shadow: configure the router, read the comparison, promote or roll back."""

from __future__ import annotations

import altair as alt
import streamlit as st

from release_ui import state, views
from release_ui.client import ApiError

st.title("Canary and shadow")
st.caption("Every change here goes through the gateway's admin API under its release lock.")
state.show_flash()
state.require_token()

try:
    router = state.read("router")
    models = state.read("models")
    report = state.read("compare")
except ApiError as exc:
    state.show_error(exc)
    st.stop()


def _write(action: str, call) -> None:
    """Run an admin write, then rerun with a message; gateway errors are shown, not raised."""
    try:
        result = call()
    except ApiError as exc:
        detail = exc.detail if isinstance(exc.detail, dict) else {}
        failing = views.failing_gates(detail.get("promotion_gates"))
        message = exc.message + (f" Failing gates: {', '.join(failing)}." if failing else "")
        state.flash("error", f"{action} failed: {message}")
    else:
        state.flash("success", f"{action} done. " + _summary(action, result))
    for key in ("confirm_promote", "confirm_rollback"):  # a confirmation is good for one action
        st.session_state.pop(key, None)
    state.invalidate()
    st.rerun()


def _summary(action: str, result: dict) -> str:
    if action == "Promote":
        return f"{result.get('promoted')} is production (was {result.get('previous_production')})."
    if action == "Rollback":
        return (
            f"Production is back on {result.get('production_version')} "
            f"(rolled back from {result.get('rolled_back_from')})."
        )
    if action == "Reset window":
        return f"New comparison window {result.get('window_id')}."
    return (
        f"Candidate {result.get('candidate_version') or 'none'}, mode {result.get('mode')}, "
        f"canary {result.get('canary_percent', 0):g}%."
    )


production = router.get("production_version")
# What the page showed when the button was pressed: this run may have read something newer.
seen_production = st.session_state.get("seen_production", production)
versions = [v["version"] for v in models.get("versions", []) if v["version"] != production]

st.subheader("Router")
with st.form("router"):
    c1, c2, c3 = st.columns([2, 2, 3])
    options = ["(none)", *versions]
    current = router.get("candidate_version") or "(none)"
    candidate = c1.selectbox(
        "Candidate version", options, index=options.index(current) if current in options else 0
    )
    mode = c2.radio(
        "Mode",
        ["off", "shadow", "canary"],
        horizontal=True,
        index=["off", "shadow", "canary"].index(router.get("mode", "off")),
    )
    percent = c3.slider(
        "Canary percent",
        0.0,
        100.0,
        float(router.get("canary_percent", 0.0)),
        1.0,
        help="Share of request ids (by SHA-256 bucket) answered by the candidate.",
    )
    st.caption(views.MODE_HELP[mode])
    if st.form_submit_button("Apply router change", type="primary"):
        if candidate == "(none)":
            _write("Router change", lambda: state.client().configure_router(clear_candidate=True))
        else:
            _write(
                "Router change",
                lambda: state.client().configure_router(
                    candidate_version=candidate, mode=mode, canary_percent=percent
                ),
            )

st.subheader("Comparison")
st.caption(
    f"Window `{report.get('window_id') or 'n/a'}`, {report.get('logged_records', 0)} records "
    f"in the {report.get('log_backend')} log. Agreement and probability delta use only requests "
    "that both versions scored."
)
m1, m2, m3, m4 = st.columns(4)
cand_stats = (report.get("versions") or {}).get(report.get("candidate_version") or "", {})
m1.metric("Paired samples", report.get("paired_samples", 0), border=True)
m2.metric("Agreement rate", views.percent(report.get("agreement_rate"), 2), border=True)
m3.metric("Mean probability delta", views.number(report.get("mean_probability_delta"), 4), border=True)
m4.metric(
    "Candidate error rate",
    views.percent(cand_stats.get("error_rate"), 2) if cand_stats else "n/a",
    border=True,
)

latency = views.latency_long(report)
left, right = st.columns(2, gap="large")
with left:
    st.markdown("**Latency per version**")
    if latency.empty:
        st.info("No scored requests in this window yet.")
    else:
        chart = (
            alt.Chart(latency)
            .mark_bar()
            .encode(
                x=alt.X("latency_ms:Q", title="milliseconds"),
                y=alt.Y("version:N", title=None),
                yOffset="percentile:N",
                color=alt.Color(
                    "percentile:N",
                    scale=alt.Scale(range=["#93c5fd", "#2563eb"]),
                    legend=alt.Legend(orient="bottom"),
                ),
                tooltip=["version", "percentile", alt.Tooltip("latency_ms:Q", format=".3f")],
            )
            .properties(height=180)
        )
        st.altair_chart(chart, width="stretch")
with right:
    st.markdown("**Traffic and errors**")
    st.dataframe(
        views.comparison_table(report)[["version", "role", "served", "mirrored", "errors", "error_rate"]],
        hide_index=True,
        column_config={"error_rate": st.column_config.NumberColumn("error rate", format="percent")},
    )

st.subheader("Promotion gates")
gates = report.get("promotion_gates") or {}
st.dataframe(views.gate_table(gates), hide_index=True, width="stretch")
offline = report.get("offline_metrics") or {}
if offline:
    st.caption(
        "Offline ROC AUC from the registry: "
        + ", ".join(f"{role} {views.number(m.get('roc_auc'), 4)}" for role, m in offline.items())
    )

st.subheader("Actions")
a1, a2, a3 = st.columns(3, gap="large")
with a1:
    st.markdown("**Promote the candidate**")
    st.caption("The gateway evaluates the gates again and refuses with 409 if any fails.")
    ok = st.checkbox(
        "I reviewed the evidence above", key="confirm_promote", disabled=not router.get("candidate_version")
    )
    if st.button("Promote", type="primary", disabled=not (ok and router.get("candidate_version"))):
        _write("Promote", lambda: state.client().promote(seen_production))
with a2:
    st.markdown("**Roll back production**")
    history = models.get("production_history") or []
    st.caption(f"Restores {history[-1]}." if history else "No earlier production version to restore.")
    ok_rb = st.checkbox("Roll back now", key="confirm_rollback", disabled=not history)
    if st.button("Roll back", disabled=not (ok_rb and history)):
        _write("Rollback", lambda: state.client().rollback(seen_production))
with a3:
    st.markdown("**Start a new comparison window**")
    st.caption("Old records stay in the log; the report reads only the new window.")
    if st.button("Reset window"):
        _write("Reset window", lambda: state.client().reset_compare())

st.session_state["seen_production"] = production
