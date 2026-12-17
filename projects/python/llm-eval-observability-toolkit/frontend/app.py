# LLM Observability dashboard: Streamlit entry point.
#
#     API_BASE_URL=http://localhost:8000 streamlit run app.py
#
# Every page reads the llmobs HTTP API through obs_ui.client; nothing here opens a database.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from obs_ui import state

st.set_page_config(page_title="LLM Observability", page_icon=":material/monitoring:", layout="wide")

pages = st.navigation(
    {
        "Live traffic": [
            st.Page("pages/overview.py", title="Overview", icon=":material/dashboard:", default=True),
            st.Page("pages/traces.py", title="Trace explorer", icon=":material/account_tree:"),
            st.Page("pages/alerts.py", title="Alerts", icon=":material/notifications:"),
        ],
        "Offline evaluation": [
            st.Page("pages/offline.py", title="Run comparison", icon=":material/compare_arrows:"),
        ],
    }
)
state.sidebar()
pages.run()
