# Search debug page: the same query through BM25, dense and fused retrieval, with each chunk's
# rank in every list, to see what fusion adds or loses.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from rag_ui import state, views

st.title("Search debug")
st.caption("BM25 and dense rankings side by side with Reciprocal Rank Fusion (k = 60).")

with st.form("search_form"):
    query = st.text_input("Query", key="query", placeholder="chargeback time limit")
    c1, c2 = st.columns(2)
    k = c1.slider("Top k", 3, 20, 10, key="k")
    as_of = c2.text_input("As of (YYYY-MM-DD, optional)", key="search_as_of")
    run = st.form_submit_button("Search", type="primary")

if run and query.strip():
    c = state.client()
    args = (query.strip(), k)
    day = as_of.strip() or None
    found = {mode: state.read_or_stop(c.search, *args, mode, day) for mode in ("hybrid", "bm25")}
    if found["hybrid"].get("ranking_note"):  # no embedding service: dense mode has nothing to rank with
        found["dense"] = {"results": []}
    else:
        found["dense"] = state.read_or_stop(c.search, *args, "dense", day)
    st.session_state["search_results"] = found

res = st.session_state.get("search_results")
if res:
    if res["hybrid"].get("ranking_note"):
        st.warning(res["hybrid"]["ranking_note"])
    rows = views.rank_comparison(res["hybrid"], res["bm25"], res["dense"])
    st.subheader("Ranks per retriever")
    st.dataframe(rows, hide_index=True, width="stretch")
    only = [r["chunk"] for r in rows if r["fused"] is None]
    if only:
        st.info(f"{len(only)} chunk(s) in a single retriever's top k did not make the fused top k.")
    st.subheader("Fused results")
    st.dataframe(views.retrieval_rows(res["hybrid"]), hide_index=True, width="stretch")
