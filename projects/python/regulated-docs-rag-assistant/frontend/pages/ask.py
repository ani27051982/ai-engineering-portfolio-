# Ask page: a question, an optional as-of date and retrieval mode; the answer with citation
# chips that open the cited section, or the refusal with its reason code.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import streamlit as st

from rag_ui import state, views

st.title("Ask the policies")
st.caption("Every sentence must cite a retrieved section; anything unsupported is removed or refused.")

with st.form("ask_form"):
    question = st.text_area("Question", key="question", placeholder="How often are high risk customers reviewed?")
    c1, c2, c3 = st.columns(3)
    mode = c1.selectbox("Retrieval", ["hybrid", "bm25", "dense"], key="mode")
    use_date = c2.checkbox("Answer as of a past date", key="use_as_of")
    as_of = c3.date_input("As of", key="as_of")
    submitted = st.form_submit_button("Ask", type="primary")

if submitted and question.strip():
    st.session_state["answer"] = state.read_or_stop(
        state.client().ask, question.strip(), as_of.isoformat() if use_date and as_of else None, mode
    )

answer = st.session_state.get("answer")
if answer:
    if answer["refused"]:
        st.warning(f"**Refused: {answer['refusal_reason']}**  \n{views.refusal_label(answer['refusal_reason'])}")
        st.write(answer["answer"])
        if answer.get("refusal_detail"):
            st.caption(answer["refusal_detail"])
    else:
        st.markdown(answer["answer"])
        st.caption("Citations (open one to read the section in force):")
        cols = st.columns(max(len(answer["citations"]), 1))
        for col, cit in zip(cols, answer["citations"], strict=False):
            with col.popover(views.chip_label(cit)):
                sec = state.read_or_stop(state.client().section, cit["doc_id"], cit["version"], cit["section"])
                st.markdown(f"**{sec['title']}** v{sec['version']}, \u00a7{sec['section']} {sec['heading']}")
                st.write(sec["text"])
    for note in views.answer_notes(answer):
        st.info(note)
    rows = views.sentence_rows(answer)
    if rows:
        with st.expander("Citation check"):
            st.dataframe(rows, hide_index=True, width="stretch")
    if answer["retrieval"]:
        with st.expander("Retrieved chunks"):
            st.dataframe(views.retrieval_rows(answer), hide_index=True, width="stretch")
    st.caption(
        f"request {answer['request_id']}, mode {answer['mode']}, as of {answer['as_of']}, "
        f"support {answer['support']}, {answer['latency_ms']:.1f} ms"
    )
