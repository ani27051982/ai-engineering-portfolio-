# Alerts: pending, firing and resolved alerts from the rules in config/alert_rules.yaml.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from obs_ui import state, views

st.title("Alerts")
choice = st.radio("State", ["all", "firing", "pending", "resolved"], horizontal=True, key="state")
alerts = state.read_or_stop("alerts", None if choice == "all" else choice)
firing = [a for a in alerts if a["state"] == "firing"]
if firing:
    st.error(f"{len(firing)} alert(s) firing: " + ", ".join(a["rule"] for a in firing))
elif choice in ("all", "firing"):
    st.success("Nothing is firing.")
if not alerts:
    st.info("No alerts in this state.")
    st.stop()
st.dataframe(views.alerts_frame(alerts), hide_index=True, width="stretch")
