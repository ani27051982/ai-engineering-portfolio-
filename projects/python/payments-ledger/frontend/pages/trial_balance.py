# Trial balance page: per currency, every account's debit or credit balance and the totals,
# which double entry keeps equal.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from ledger_ui import state, views
from ledger_ui.client import ApiError

st.title("Trial balance")

try:
    tb = state.read("trial_balance")
except ApiError as exc:
    state.show_error(exc)
    st.stop()

if tb["balanced"]:
    st.success(f"Balanced in every currency ({tb['transaction_count']} ledger transactions, as of {tb['as_of']}).")
else:
    st.error("NOT balanced: debits and credits differ for at least one currency. This is a bug; see the logs.")

frames = views.trial_balance_frames(tb)
if not frames:
    st.info("No postings yet.")
for currency, frame in frames.items():
    cur = next(c for c in tb["currencies"] if c["currency"] == currency)
    st.subheader(f"{currency} {'balanced' if cur['balanced'] else 'NOT balanced'}")
    st.dataframe(frame, hide_index=True, width="stretch")
