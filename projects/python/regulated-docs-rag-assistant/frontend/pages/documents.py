# Documents and audit page: document versions with what is in force on a date, the recent
# audit trail, and the per-document statistics built from answers.v1 events.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from rag_ui import state
from rag_ui.client import ApiError

st.title("Documents and audit")
c = state.client()

as_of = st.text_input("In force on (YYYY-MM-DD, empty for today)", key="docs_as_of")
docs = state.read_or_stop(c.documents, as_of.strip() or None)
st.dataframe(
    [
        {
            "doc_id": d["doc_id"],
            "version": d["version"],
            "effective": d["effective_date"],
            "in force": d["in_force"],
            "title": d["title"],
            "owner": d["owner"],
            "chunks": d["chunks"],
            "supersedes": d["supersedes"] or "",
        }
        for d in docs
    ],
    hide_index=True,
    width="stretch",
)

st.subheader("Recent questions (audit log)")
try:
    audit = c.recent_audit(20)
except ApiError as exc:
    if exc.status_code != 401:
        state.stop_with(exc)
    audit = None
if audit is None:
    st.info("The audit log needs an API key (sidebar).")
elif not audit:
    st.info("No questions yet.")
else:
    st.dataframe(
        [
            {
                "request": a["request_id"][:12],
                "at": a["created_at"][:19],
                "question": a["question"],
                "refused": a["refused"],
                "reason": a["refusal_reason"] or "",
                "cited": ", ".join(x["chunk_id"] for x in a["citations"]),
            }
            for a in audit
        ],
        hide_index=True,
        width="stretch",
    )

st.subheader("Statistics per document")
stats = state.read_or_stop(c.stats)
st.caption(f"Built from answers.v1 events ({stats['events']}).")
st.dataframe(stats["document_stats"], hide_index=True, width="stretch")
if stats["refusal_stats"]:
    st.bar_chart(stats["refusal_stats"], horizontal=True)
