# Author: Animesh Kumar Dubey

"""SQL Analyst: Streamlit entry point.

    API_BASE_URL=http://localhost:8000 streamlit run app.py

Every page reads the text-to-SQL analytics HTTP API (``make run`` in the project folder) through
``sql_ui.client``; nothing here imports ``sqlagent`` or opens the warehouse.
"""

from __future__ import annotations

import streamlit as st

from sql_ui import state

st.set_page_config(page_title="SQL Analyst", page_icon=":material/query_stats:", layout="wide")

# URL paths that do not collide with the API's own (/ask, /schema, /history, /evaluation), so
# one Ingress host can send /api to the API and everything else to this app.
pages = st.navigation(
    {
        "Analyse": [
            st.Page("pages/overview.py", title="Overview", icon=":material/dashboard:", default=True),
            st.Page("pages/ask.py", title="Ask a question", icon=":material/forum:", url_path="question"),
            st.Page("pages/history.py", title="Query history", icon=":material/history:", url_path="past-questions"),
        ],
        "Reference and quality": [
            st.Page("pages/schema.py", title="Schema explorer", icon=":material/schema:", url_path="explorer"),
            st.Page("pages/evaluation.py", title="Evaluation", icon=":material/fact_check:", url_path="quality"),
        ],
    }
)
state.sidebar()
pages.run()
