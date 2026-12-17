# Author: Animesh Kumar Dubey

"""Ask: question in, guarded SQL, result table, chart, assumptions, definitions and feedback out."""

from __future__ import annotations

import streamlit as st

from sql_ui import state, views
from sql_ui.client import ApiError

st.title("Ask a question")

schema = state.read_or_stop("schema")
examples = [e["question"] for e in schema.get("examples") or []]

with st.form("ask", border=True):
    question = st.text_area(
        "Question",
        placeholder="For example: Net revenue by store region in 2025",
        max_chars=1000,
        height=90,
    )
    if examples:
        st.caption("Verified examples you can adapt: " + " | ".join(examples[:4]))
    submitted = st.form_submit_button("Ask", type="primary")

if submitted:
    if len(question.strip()) < 3:
        st.warning("Type a question of at least three characters.")
    else:
        try:
            with st.spinner("Retrieving schema, writing and checking SQL..."), state.client() as c:
                st.session_state[state.ANSWER_STATE] = c.ask(question.strip())
            state.invalidate()
        except ApiError as exc:
            state.show_error(exc)

answer = st.session_state.get(state.ANSWER_STATE)
if not answer:
    st.info("Ask a question to see the generated SQL, the result and a suggested chart.")
    st.stop()

text, colour = views.status_label(answer.get("status", ""))
st.badge(text, color=colour)
st.markdown(f"**{answer.get('question', '')}**")
st.write(answer.get("summary", ""))
st.caption(
    f"Generator: {views.generator_label(answer)}. "
    + (f"Region: {answer['tenant']}. " if answer.get("tenant") else "")
    + views.timings_text(answer)
)

if answer.get("status") == "answered":
    number = views.number_value(answer)
    spec = views.chart_spec(answer)
    if number is not None:
        st.metric(answer["columns"][0].replace("_", " ").capitalize(), number)
    elif spec is not None:
        st.vega_lite_chart(spec, width="stretch")
    frame = views.result_frame(answer)
    st.dataframe(frame, hide_index=True)
    if answer.get("truncated"):
        st.caption(f"Only the first {answer.get('row_count')} rows are shown (the API's row limit).")

if answer.get("sql"):
    st.subheader("SQL")
    st.code(answer["sql"], language="sql")
    if answer.get("executed_sql"):
        with st.expander("SQL as executed (after the guard's rewrite)"):
            st.code(answer["executed_sql"], language="sql")
            st.caption(
                "The guard qualified the tables with the warehouse schema, added the row limit"
                + (f" and the {answer['tenant']} region filter" if answer.get("tenant") else "")
                + "."
            )

if answer.get("assumptions"):
    st.subheader("Assumptions")
    for a in answer["assumptions"]:
        st.markdown(f"- {a}")

if answer.get("definitions"):
    st.subheader("Definitions used")
    st.dataframe(views.definitions_frame(answer["definitions"]), hide_index=True)

if answer.get("attempts"):
    with st.expander(f"Guard and repair attempts ({len(answer['attempts'])})"):
        st.dataframe(views.attempts_frame(answer), hide_index=True)

if answer.get("status") in {"answered", "empty", "blocked", "error"} and answer.get("query_id"):
    st.subheader("Was this right?")
    up, down = st.columns(2)
    rating = None
    if up.button("Correct", icon=":material/thumb_up:", width="stretch"):
        rating = "up"
    if down.button("Wrong", icon=":material/thumb_down:", width="stretch"):
        rating = "down"
    with st.expander("Suggest corrected SQL"), st.form("correction"):
        corrected = st.text_area("Corrected SQL", value=answer.get("sql") or "", height=150)
        comment = st.text_input("Comment (optional)")
        if st.form_submit_button("Send correction"):
            rating = "down"
        else:
            corrected, comment = None, None
    if rating:
        try:
            with state.client() as c:
                sent = c.feedback(answer["query_id"], rating, corrected, comment)
            how = "queued on Kafka" if sent.get("delivery") == "kafka" else "recorded"
            st.success(
                f"Thanks, your feedback was {how}. SQL you approve or correct becomes a candidate example; a "
                "reviewer approves it before the agent reuses it."
            )
        except ApiError as exc:
            state.show_error(exc)
