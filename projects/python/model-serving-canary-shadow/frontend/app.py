# Author: Animesh Kumar Dubey

"""Release Control: Streamlit entry point.

    API_BASE_URL=http://localhost:8000 streamlit run app.py

Every page reads the gateway's HTTP API through ``release_ui.client``; nothing here
touches the registry, Redis, Kafka or Postgres directly.
"""

from __future__ import annotations

import streamlit as st

from release_ui import state

st.set_page_config(page_title="Release Control", page_icon=":material/rocket_launch:", layout="wide")

pages = st.navigation(
    {
        "Release": [
            st.Page("pages/overview.py", title="Overview", icon=":material/dashboard:", default=True),
            st.Page("pages/release.py", title="Canary and shadow", icon=":material/call_split:"),
            st.Page("pages/models.py", title="Model versions", icon=":material/inventory_2:"),
        ],
        "Try it": [
            st.Page("pages/playground.py", title="Prediction playground", icon=":material/science:"),
        ],
    }
)
state.sidebar()
pages.run()
