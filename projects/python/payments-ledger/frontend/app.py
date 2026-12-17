# Ledger Console: Streamlit entry point.
#
# Author: Animesh Kumar Dubey

"""Run with ``API_BASE_URL=http://localhost:8000 streamlit run app.py``. Every page reads
the ledger's HTTP API through ``ledger_ui.client``."""

from __future__ import annotations

import streamlit as st

from ledger_ui import state

st.set_page_config(page_title="Ledger Console", page_icon=":material/account_balance:", layout="wide")

pages = st.navigation(
    {
        "Payments": [
            st.Page("pages/payments.py", title="Payments", icon=":material/payments:", default=True),
        ],
        "Ledger": [
            st.Page("pages/accounts.py", title="Accounts and balances", icon=":material/account_balance_wallet:"),
            st.Page("pages/trial_balance.py", title="Trial balance", icon=":material/balance:"),
        ],
        "Settlement": [
            st.Page("pages/reconciliation.py", title="Reconciliation", icon=":material/fact_check:"),
        ],
    }
)
state.sidebar()
pages.run()
