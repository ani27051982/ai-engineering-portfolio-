# Accounts page: pick an account with activity and see its balance (on its normal side)
# and its latest postings.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from ledger_ui import state, views
from ledger_ui.client import ApiError

st.title("Accounts and balances")
st.caption("Balances are cached per account and updated in the same transaction as the postings.")

try:
    tb = state.read("trial_balance")
except ApiError as exc:
    state.show_error(exc)
    st.stop()

options = views.account_options(tb)
if not options:
    st.info("No account has postings yet.")
    st.stop()

choice = st.selectbox("Account", list(options), key="account_choice")
account_id = options[choice]
try:
    balance = state.read("balance", account_id)
    postings = state.read("postings", account_id, 50)
except ApiError as exc:
    state.show_error(exc)
    st.stop()

c1, c2, c3, c4 = st.columns(4)
c1.metric("Balance", views.money(balance["balance"], balance["currency"]), border=True)
c2.metric("Normal side", balance["normal_side"], border=True)
c3.metric("Debits", views.money(balance["debits"], balance["currency"]), border=True)
c4.metric("Credits", views.money(balance["credits"], balance["currency"]), border=True)
st.caption(f"{balance['type']} account {balance['code']} ({balance['account_id']}), version {balance['version']}")
st.subheader("Latest postings")
st.dataframe(views.account_postings_frame(postings), hide_index=True, width="stretch")
