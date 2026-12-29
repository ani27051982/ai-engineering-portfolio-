# Ledger Console: Streamlit entry point.
#
# Author: Animesh Kumar Dubey

"""Run with ``API_BASE_URL=http://localhost:8000 streamlit run app.py``. Every page reads
the ledger's HTTP API through ``ledger_ui.client``.

The pages are in ``screens/`` and not in ``pages/``: Streamlit serves a folder of that name by
itself until somebody has opened this file, and such a page would skip the gate below."""

from __future__ import annotations

import streamlit as st

from ledger_ui import state

st.set_page_config(page_title="Ledger Console", page_icon=":material/account_balance:", layout="wide")

pages = st.navigation(
    {
        "Payments": [
            st.Page("screens/payments.py", title="Payments", icon=":material/payments:", default=True),
        ],
        "Ledger": [
            st.Page("screens/accounts.py", title="Accounts and balances", icon=":material/account_balance_wallet:"),
            st.Page("screens/trial_balance.py", title="Trial balance", icon=":material/balance:"),
        ],
        "Settlement": [
            st.Page("screens/reconciliation.py", title="Reconciliation", icon=":material/fact_check:"),
        ],
    }
)
state.gate()
state.sidebar()
pages.run()
