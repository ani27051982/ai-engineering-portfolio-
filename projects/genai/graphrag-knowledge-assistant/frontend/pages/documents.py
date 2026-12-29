# Author: Animesh Kumar Dubey

"""Documents: what is stored and indexed, adding a markdown document and re-indexing (X-API-Key)."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from kg_ui import state, views
from kg_ui.client import ApiError

st.title("Documents")
documents = state.read_or_stop("documents")
cols = st.columns(3)
cols[0].metric("Stored", len(documents))
cols[1].metric("Indexed", sum(d["indexed"] for d in documents))
cols[2].metric("Waiting for indexing", sum(not d["indexed"] for d in documents))
st.dataframe(
    pd.DataFrame(documents, columns=["doc_id", "title", "type", "indexed", "content_hash"]).rename(
        columns={
            "doc_id": "Id",
            "title": "Title",
            "type": "Type",
            "indexed": "Indexed",
            "content_hash": "Hash",
        }
    ),
    hide_index=True,
)

has_key = bool(state.api_key())
if not has_key:
    st.info("Adding documents and re-indexing need an API key: set it in the sidebar.", icon=":material/key:")

st.subheader("Add a document")
st.caption(
    "Markdown, optionally with front matter (id, title, type, entity). Without Kafka the API indexes it in the "
    "request (201); with Kafka it answers 202 and the extraction worker indexes it."
)
with st.form("add_document", clear_on_submit=False):
    content = st.text_area("Markdown", key="doc_content", height=220)
    doc_id = st.text_input("Document id (optional)", key="doc_id", help="Lower case letters, digits, '.', '_' or '-'.")
    add = st.form_submit_button("Add document", type="primary", disabled=not has_key)
if add:
    if not content.strip():
        st.warning("Paste the document's markdown first.")
    else:
        try:
            with state.client() as c:
                result = c.add_document(content, doc_id.strip() or None)
        except ApiError as exc:
            state.show_error(exc)
        else:
            state.invalidate()
            status = result.get("status")
            if result["http_status"] == 202:
                st.success(f"`{result['doc_id']}` stored and queued for the extraction worker.")
            elif result["http_status"] == 200:
                st.success(f"`{result['doc_id']}` is unchanged and already indexed.")
            else:
                st.success(
                    f"`{result['doc_id']}` {result.get('result')} and {status}: graph revision "
                    f"{result.get('graph_revision')}, {result.get('chunks_extracted')} chunks extracted."
                )

st.subheader("Re-index")
mode = st.radio(
    "Mode",
    ["incremental", "full"],
    horizontal=True,
    key="index_mode",
    captions=["Only documents whose hash changed", "Re-extract every document"],
)
if st.button("Run indexing", disabled=not has_key):
    try:
        with st.spinner("Indexing..."), state.client() as c:
            outcome = c.reindex(mode)
    except ApiError as exc:
        state.show_error(exc)
    else:
        state.invalidate()
        run = outcome["run"]
        done = st.warning if run.get("failures") else st.success
        done(
            f"Run {run['status']}: {run['docs_seen']} documents seen, {run['docs_extracted']} extracted, "
            f"{run['reports_generated']} reports generated, graph revision {run['graph_revision']}."
        )
        for failure in run.get("failures", []):
            st.markdown(f"- failed and still pending: {views.plain(failure)}")
        st.json(outcome["stats"], expanded=False)
