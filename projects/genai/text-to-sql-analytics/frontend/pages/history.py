# Author: Animesh Kumar Dubey

"""Query history: this user's questions from the query log, newest first."""

from __future__ import annotations

import altair as alt
import streamlit as st

from sql_ui import state, views

st.title("Query history")
st.caption(
    f"Questions asked as `{state.user_id()}`, read from the audit log (sql.query.executed events written to "
    "Postgres by the audit worker, or in process without Kafka)."
)

limit = st.slider("Questions to show", 10, 200, 50, step=10)
items = state.read_or_stop("history", limit)
if not items:
    st.info(
        "No questions yet for this user. Ask one on the Ask page; with Kafka it appears once the audit "
        "worker has written it."
    )
    st.stop()

cols = st.columns(3)
cols[0].metric("Questions", len(items))
answered = sum(i.get("status") == "answered" for i in items)
cols[1].metric("Answered", f"{answered} ({views.pct(answered / len(items), 0)})")
cols[2].metric("Repaired", sum((i.get("repairs") or 0) > 0 for i in items))

left, right = st.columns([3, 1])
with left:
    st.dataframe(views.history_frame(items), hide_index=True)
with right:
    chart = (
        alt.Chart(views.status_counts(items))
        .mark_bar(color="#2563eb")
        .encode(x=alt.X("Questions:Q"), y=alt.Y("Status:N", sort="-x", title=None), tooltip=["Status", "Questions"])
    )
    st.altair_chart(chart, width="stretch")

choice = st.selectbox(
    "Show the SQL of",
    range(len(items)),
    format_func=lambda i: f"{items[i].get('occurred_at', '')[:19]}  {items[i].get('question', '')}",
)
item = items[choice]
if item.get("sql"):
    st.code(item["sql"], language="sql")
    with st.expander("SQL as executed"):
        st.code(item.get("executed_sql") or "", language="sql")
else:
    st.info(f"No SQL for this question (status {item.get('status')}).")
if item.get("error"):
    st.error(item["error"])
