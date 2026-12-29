# Author: Animesh Kumar Dubey

"""Ask: one question in a chosen mode, or the same question in all four modes side by side."""

from __future__ import annotations

from typing import Any

import altair as alt
import streamlit as st

from kg_ui import state, views
from kg_ui.client import MODES, ApiError

# Two of the project's own example questions (the Makefile's `make ask` and `make ask-global`).
EXAMPLES = (
    "Who leads the team that owns the service affected by INC-2041?",
    "What are the recurring root causes across incidents?",
)
RESULT_STATE = "ask_result"
SUPPORT_HELP = (
    "Weighted share of the question's terms that the retrieved evidence contains (rare terms count more). "
    "It is measured before the answer is written; below the API's MIN_SUPPORT the question is refused."
)


def _use_example() -> None:
    example = st.session_state.get("example")
    if example:
        st.session_state["question"] = example


def _community_titles() -> dict[str, str]:
    try:
        return {c["id"]: c.get("title") or "" for c in state.read("communities", None)}
    except ApiError:
        return {}


def _citations(result: dict[str, Any]) -> None:
    if not result.get("citations"):
        st.caption("No citations.")
        return
    for c in result["citations"]:
        mark = ":material/check_circle:" if c.get("grounded") else ":material/error:"
        with st.expander(f"[{c['n']}] {views.plain(c['title'])} · {views.plain(c['section'])}", icon=mark):
            st.markdown(views.plain(c["snippet"]))
            st.caption(f"chunk `{c['chunk_id']}` · " + ("grounded" if c.get("grounded") else "not grounded"))


def _one(result: dict[str, Any], asked: str) -> None:
    if result.get("refused"):
        st.warning(f"Refused: {views.plain(result.get('reason') or 'not enough support in the documents')}.")
    st.markdown(views.answer_markdown(result))
    citations = result.get("citations", [])
    cols = st.columns(5)
    cols[0].metric("Answered with", result.get("mode"))
    cols[1].metric("Support", f"{result.get('support', 0):.2f}", help=SUPPORT_HELP)
    cols[2].metric("Citations", f"{sum(1 for c in citations if c.get('grounded'))}/{len(citations)} grounded")
    cols[3].metric("Prompt tokens (est.)", result.get("prompt_tokens_estimate"))
    cols[4].metric("Latency", f"{result.get('latency_ms')} ms", help=f"Answer cache: {result.get('cache') or 'n/a'}")
    caption = f"Route: {views.route_label(result, asked)} · generator `{result.get('generator')}`"
    if views.is_stand_in(result.get("generator")):
        caption += " (offline stand-in)"
    st.caption(caption)

    tabs = st.tabs(["Citations", "Graph path", "Communities", "Dropped sentences"])
    with tabs[0]:
        _citations(result)
    with tabs[1]:
        if result.get("entity_path"):
            st.caption("Seeds: " + views.plain(", ".join(result.get("seeds", []))))
            st.graphviz_chart(views.path_dot(result["entity_path"], result.get("path_relations", [])))
        else:
            st.info(f"The {result.get('mode')} mode does not walk entity relations, so there is no path.")
    with tabs[2]:
        if result.get("communities"):
            titles = _community_titles()
            for cid in result["communities"]:
                st.markdown(f"- `{cid}` {views.plain(titles.get(cid, ''))}")
        else:
            st.info("No community reports were used for this answer.")
    with tabs[3]:
        if result.get("dropped_sentences"):
            for sentence in result["dropped_sentences"]:
                st.markdown(f"- {views.plain(sentence['text'])} ({views.plain(sentence['issue'])})")
        else:
            st.caption("The citation validator dropped nothing.")


def _compare(results: dict[str, dict[str, Any]]) -> None:
    frame = views.compare_frame(results)
    st.dataframe(frame, hide_index=True)
    cols = st.columns(len(results))
    for col, (asked, result) in zip(cols, results.items(), strict=True):
        with col, st.container(border=True):
            st.subheader(asked)
            st.caption(views.route_label(result, asked))
            if result.get("refused"):
                st.warning(f"Refused: {views.plain(result.get('reason'))}")
            else:
                st.markdown(views.answer_markdown(result))
            with st.expander(f"{len(result.get('citations', []))} citations"):
                _citations(result)
    chart = (
        alt.Chart(frame)
        .mark_bar(color="#0f766e")
        .encode(
            x=alt.X("Asked:N", sort=list(MODES), title="Mode"),
            y=alt.Y("Prompt tokens (est.):Q"),
            tooltip=["Asked", "Answered with", "Prompt tokens (est.)", "Support", "Citations"],
        )
        .properties(height=220, title="Context size per mode")
    )
    st.altair_chart(chart, width="stretch")


st.title("Ask and compare modes")
st.selectbox(
    "Example questions",
    EXAMPLES,
    index=None,
    key="example",
    on_change=_use_example,
    placeholder="Pick an example, or type your own question below",
)
with st.form("ask"):
    question = st.text_area("Question", key="question", max_chars=1000, height=80)
    mode = st.radio(
        "Mode",
        MODES,
        horizontal=True,
        key="mode",
        captions=[views.MODE_HELP[m] for m in MODES],
    )
    compare = st.checkbox("Compare all four modes side by side", key="compare")
    submitted = st.form_submit_button("Ask", type="primary")

if submitted:
    text = (question or "").strip()
    if len(text) < 3:
        st.warning("Type a question of at least 3 characters.")
    else:
        asked = list(MODES) if compare else [mode]
        results: dict[str, dict[str, Any]] = {}
        try:
            with st.spinner("Asking..."), state.client() as c:
                for m in asked:
                    results[m] = c.query(text, m)
        except ApiError as exc:
            st.session_state.pop(RESULT_STATE, None)
            state.show_error(exc)
        else:
            st.session_state[RESULT_STATE] = {"question": text, "compare": compare, "results": results}

shown = st.session_state.get(RESULT_STATE)
if shown:
    st.divider()
    st.markdown(f"**{views.plain(shown['question'])}**")
    if shown["compare"]:
        _compare(shown["results"])
    else:
        (asked_mode, result), *_ = shown["results"].items()
        _one(result, asked_mode)
