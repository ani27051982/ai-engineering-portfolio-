# Author: Animesh Kumar Dubey

"""Eval Dashboard: Streamlit entry point.

    API_BASE_URL=http://localhost:8000 streamlit run app.py

Every page reads the eval harness's read-only HTTP API (``python -m evalh serve``) through
``eval_ui.client``; nothing here opens Postgres, Kafka or a results file directly.
"""

from __future__ import annotations

import streamlit as st

from eval_ui import state

st.set_page_config(page_title="Eval Dashboard", page_icon=":material/fact_check:", layout="wide")

pages = st.navigation(
    {
        "Quality gate": [
            st.Page("pages/overview.py", title="Overview", icon=":material/dashboard:", default=True),
            st.Page("pages/diff.py", title="Regression diff", icon=":material/difference:"),
        ],
        "Explore": [
            st.Page("pages/runs.py", title="Runs and cases", icon=":material/list_alt:"),
            st.Page("pages/trends.py", title="Trends", icon=":material/trending_up:"),
            st.Page("pages/suites.py", title="Suites", icon=":material/folder_open:"),
        ],
    }
)
state.sidebar()
pages.run()
