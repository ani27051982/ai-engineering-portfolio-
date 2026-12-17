# Author: Animesh Kumar Dubey

"""Suites: the suite files the API knows, their cases, and how many runs each has."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from eval_ui import state, views

st.title("Suites")
suites = state.read_or_stop("suites")
if not suites:
    st.info("The API lists no suites: check EVALH_SUITES_DIR on the API, or run a suite first.")
    st.stop()

st.dataframe(
    pd.DataFrame(
        [
            {
                "suite": s["name"],
                "file": s.get("file") or "(runs only)",
                "cases": s.get("cases"),
                "critical": s.get("critical_cases"),
                "judged": s.get("judged_cases"),
                "checks": s.get("checks"),
                "trials": s.get("trials"),
                "runs": s["runs"],
            }
            for s in suites
        ]
    ),
    hide_index=True,
)

name = st.selectbox("Suite", [s["name"] for s in suites], key="suite_name")
suite = state.read_or_stop("suite", name)
st.markdown(f"### {suite['name']}")
if suite.get("description"):
    st.write(suite["description"])
st.caption(f"Default target {suite.get('target') or 'n/a'}, {suite.get('trials') or 'n/a'} trials per case.")

if suite["latest"]:
    st.markdown("**Latest run per agent**")
    cols = st.columns(min(4, len(suite["latest"])))
    for i, latest in enumerate(suite["latest"]):
        gate = "gate " + (
            "pass" if latest["gate_passed"] else "FAIL" if latest["gate_passed"] is False else "not run"
        )
        cols[i % len(cols)].metric(
            latest["target"],
            views.percent(latest["pass_rate"]),
            gate,
            delta_color="off",
            border=True,
            help=f"Gate of run {latest['run_id']}",
        )

if suite["case_definitions"]:
    st.markdown("**Cases**")
    st.dataframe(
        pd.DataFrame(
            [
                {
                    "case": c["id"],
                    "critical": c["critical"],
                    "tags": ", ".join(c.get("tags") or []),
                    "checks": ", ".join(ch["type"] for ch in c.get("checks") or []),
                    "judged": c.get("judge") is not None,
                    "input": c["input"]["message"],
                }
                for c in suite["case_definitions"]
            ]
        ),
        hide_index=True,
    )
else:
    st.caption("No suite file for this suite on the API side: it is known only from its runs.")
