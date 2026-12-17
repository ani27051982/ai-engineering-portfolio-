# Author: Animesh Kumar Dubey

"""Knowledge Graph Explorer: Streamlit entry point.

    API_BASE_URL=http://localhost:8000 streamlit run app.py

Every page reads the GraphRAG knowledge assistant's HTTP API (``make run`` in the project folder)
through ``kg_ui.client``; nothing here imports ``graphrag_kb`` or opens the graph store.
"""

from __future__ import annotations

import streamlit as st

from kg_ui import state

st.set_page_config(page_title="Knowledge Graph Explorer", page_icon=":material/hub:", layout="wide")

# Explicit URL paths that do not collide with the API's own paths (/entities, /communities,
# /evaluation, /documents...), so one Ingress host can route the API paths to the API and the
# rest to this app.
pages = st.navigation(
    {
        "Ask": [
            st.Page("pages/overview.py", title="Overview", icon=":material/dashboard:", default=True),
            st.Page("pages/ask.py", title="Ask and compare modes", icon=":material/forum:", url_path="ask"),
        ],
        "Explore the graph": [
            st.Page("pages/entities.py", title="Entities", icon=":material/account_tree:", url_path="explore"),
            st.Page(
                "pages/communities.py",
                title="Communities and reports",
                icon=":material/workspaces:",
                url_path="community-reports",
            ),
        ],
        "Quality and content": [
            st.Page("pages/evaluation.py", title="Evaluation", icon=":material/fact_check:", url_path="quality"),
            st.Page("pages/documents.py", title="Documents", icon=":material/description:", url_path="library"),
        ],
    }
)
state.sidebar()
pages.run()
