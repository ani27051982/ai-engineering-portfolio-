# Policy Assistant: Streamlit entry point with four pages (ask, search debug, evaluation,
# documents and audit) over the regrag HTTP API.
#
# Author: Animesh Kumar Dubey

"""API_BASE_URL=http://localhost:8000 streamlit run app.py"""

from __future__ import annotations

import streamlit as st

from rag_ui import state

st.set_page_config(page_title="Policy Assistant", page_icon=":material/policy:", layout="wide")

pages = st.navigation(
    [
        st.Page("pages/ask.py", title="Ask", icon=":material/question_answer:", default=True),
        st.Page("pages/search.py", title="Search debug", icon=":material/manage_search:"),
        st.Page("pages/evaluation.py", title="Evaluation", icon=":material/fact_check:"),
        st.Page("pages/documents.py", title="Documents and audit", icon=":material/folder_open:"),
    ]
)
state.sidebar()
pages.run()
