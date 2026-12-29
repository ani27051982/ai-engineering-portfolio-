# Reconciliation page: upload (or paste) a processor settlement file, run it, and show the
# report; or look up a stored report by id.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from ledger_ui import state, views
from ledger_ui.client import ApiError

st.title("Reconciliation")
st.caption(
    "CSV columns: processor_ref, payment_id, amount (minor units), currency, status (SETTLED), settled_at. "
    "Running the same file again returns the stored report and changes nothing."
)

try:
    may_upload = "finance" in state.roles()
except ApiError as exc:
    state.show_error(exc)
    st.stop()

if may_upload:
    upload = st.file_uploader("Settlement file", type=["csv"], key="upload")
    pasted = st.text_area("...or paste the CSV", key="pasted", height=120)
    lookup = st.text_input("...or open a stored report by id", key="lookup")
else:
    st.info("Uploading a settlement file needs the role finance. You can open a stored report.")
    lookup = st.text_input("Open a stored report by id", key="lookup")

if may_upload and st.button("Reconcile", type="primary", key="run"):
    data = upload.getvalue() if upload is not None else pasted.encode("utf-8")
    if not data.strip():
        st.warning("Choose a file or paste its content first.")
    else:
        try:
            report, replayed = state.client().reconcile(data)
        except ApiError as exc:
            state.show_error(exc)
            st.stop()
        state.invalidate()
        st.session_state["report"] = report
        st.session_state["replayed"] = replayed
        # An id left in the lookup field must not replace this report, now or on a later rerun.
        st.session_state["looked_up"] = lookup
elif lookup != st.session_state.get("looked_up", ""):  # only when the id was just typed
    try:
        if lookup:
            st.session_state["report"] = state.read("reconciliation", lookup)
            st.session_state["replayed"] = True
        st.session_state["looked_up"] = lookup
    except ApiError as exc:
        state.show_error(exc)

report = st.session_state.get("report")
if report:
    if st.session_state.get("replayed"):
        st.info("This file was reconciled before: showing the stored report (nothing changed).")
    else:
        st.success(
            f"Reconciled {report['row_count']} file rows; {report['settlement_transaction_count']} payments settled."
        )
    by = f", uploaded by {report['by']}" if report.get("by") else ""
    st.caption(f"Report {report['id']}, file SHA-256 {report['file_sha256'][:16]}..., {report['created_at']}{by}")
    cols = st.columns(len(report["settled_amounts"]) or 1)
    for col, (currency, amount) in zip(cols, report["settled_amounts"].items(), strict=False):
        col.metric(f"Settled {currency}", views.money(amount, currency), border=True)
    st.dataframe(views.report_summary_frame(report), hide_index=True, width="stretch")
    outcome = st.selectbox("Rows", ["all", *report["summary"]], key="outcome_filter")
    st.dataframe(views.report_rows_frame(report, outcome), hide_index=True, width="stretch")
