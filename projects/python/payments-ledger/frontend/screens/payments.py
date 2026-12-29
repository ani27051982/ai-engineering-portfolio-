# Payments page: the list with state badges and filters, and one payment's detail with its
# state timeline and the postings of every ledger transaction it wrote.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from ledger_ui import state, views
from ledger_ui.client import ApiError

LIMIT = 200  # newest payments loaded

st.title("Payments")
st.caption("Every payment with its state; pick one to see its state history and its double-entry postings.")

c1, c2 = st.columns(2)
state_filter = c1.selectbox("State", ["all", *views.STATES], key="state_filter")
merchant_filter = c2.text_input("Merchant id", key="merchant_filter", placeholder="any merchant")

try:
    listing = state.read("payments", None if state_filter == "all" else state_filter, merchant_filter or None, LIMIT)
except ApiError as exc:
    state.show_error(exc)
    st.stop()

items = listing["items"]
if not items:
    st.info("No payments match. Run `make demo-live` against this API to create some.")
    st.stop()

if len(items) >= LIMIT:
    st.caption(f"Showing the latest {LIMIT} payments; the counts below cover only these. Filter to see older ones.")
counts = views.state_counts(items)
st.markdown("  ".join(f"{views.badge(s)} {n}" for s, n in counts.items()))
st.dataframe(views.payments_frame(items), hide_index=True, width="stretch")

st.subheader("Payment detail")
labels = {views.payment_label(p): p["id"] for p in items}
choice = st.selectbox("Payment", list(labels), key="payment_choice")
try:
    payment = state.read("payment", labels[choice])
    transactions = [state.read("transaction", tx) for tx in payment["ledger_transaction_ids"]]
except ApiError as exc:
    state.show_error(exc)
    st.stop()

st.markdown(f"**{payment['id']}** {views.badge(payment['state'])}")
m1, m2, m3, m4 = st.columns(4)
m1.metric("Authorized", views.money(payment["authorized_amount"], payment["currency"]), border=True)
m2.metric("Captured", views.money(payment["captured_amount"], payment["currency"]), border=True)
m3.metric("Fee", views.money(payment["fee_amount"], payment["currency"]), border=True)
m4.metric("Refunded", views.money(payment["refunded_amount"], payment["currency"]), border=True)
if payment.get("failure_reason"):
    st.warning(f"Declined by the simulated processor: {payment['failure_reason']}")
st.caption(
    f"Processor reference {payment.get('processor_ref') or 'none'}; "
    f"next actions: {', '.join(payment['allowed_actions']) or 'none'}"
)

left, right = st.columns(2, gap="large")
with left:
    st.markdown("**State timeline**")
    st.dataframe(views.timeline_frame(payment), hide_index=True, width="stretch")
with right:
    st.markdown("**Postings**")
    if transactions:
        st.dataframe(views.postings_frame(transactions), hide_index=True, width="stretch")
    else:
        st.info("No ledger postings: the payment never moved money.")
