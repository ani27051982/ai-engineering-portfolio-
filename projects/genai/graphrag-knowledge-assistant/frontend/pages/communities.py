# Author: Animesh Kumar Dubey

"""Communities and reports: the Louvain hierarchy and each community's report, findings and members."""

from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from kg_ui import state, views
from kg_ui.client import ApiError


def _open(community_id: str) -> None:
    st.session_state["community_id"] = community_id


st.title("Communities and reports")
st.caption(
    "Hierarchical Louvain communities over the entity graph. Level 0 is the finest; each community at a "
    "higher level merges communities of the level below. Global answers map-reduce over these reports."
)
everything = state.read_or_stop("communities", None)
if not everything:
    st.info("No communities yet: index the corpus first (see Documents).")
    st.stop()

levels = sorted({c["level"] for c in everything})
level = st.radio("Level", ["all", *levels], horizontal=True, key="community_level", format_func=lambda v: f"{v}")
shown = everything if level == "all" else [c for c in everything if c["level"] == level]
frame = views.communities_frame(shown)
st.dataframe(frame, hide_index=True)
chart = (
    alt.Chart(frame)
    .mark_circle(size=90, color="#0f766e", opacity=0.75)
    .encode(
        x=alt.X("Members:Q"),
        y=alt.Y("Rating:Q", scale=alt.Scale(zero=False)),
        tooltip=["Community", "Title", "Level", "Members", "Rating", "Findings"],
    )
    .properties(height=220, title="Report rating against community size")
)
st.altair_chart(chart, width="stretch")

labels = {c["id"]: views.community_label(c) for c in everything}
options = [c["id"] for c in shown]
if st.session_state.get("community_id") not in labels:
    st.session_state["community_id"] = options[0]
elif st.session_state["community_id"] not in options:
    options.insert(0, st.session_state["community_id"])
selected = st.selectbox("Community", options, key="community_id", format_func=lambda i: labels.get(i, i))

try:
    detail = state.read("community", selected)
except ApiError as exc:
    if exc.not_found:
        st.warning(f"Community `{selected}` no longer exists (communities are re-detected after indexing).")
    else:
        state.show_error(exc)
    st.stop()

report = detail.get("report")
st.header(views.plain(report["title"]) if report else selected)
cols = st.columns(4)
cols[0].metric("Level", detail["level"])
cols[1].metric("Members", detail["size"])
cols[2].metric("Rating", f"{report['rating']:.1f}" if report else "n/a")
cols[3].metric("Findings", len(report["findings"]) if report else 0)

nav = st.columns([1, 3])
if detail.get("parent_id"):
    nav[0].button(f"Parent {detail['parent_id']}", on_click=_open, args=(detail["parent_id"],))
if detail.get("children"):
    with nav[1]:
        st.caption("Child communities")
        for child in detail["children"]:
            st.button(
                f"{child['id']} ({child['size']} members)",
                key=f"child-{child['id']}",
                on_click=_open,
                args=(child["id"],),
            )

if report:
    st.markdown(views.plain(report["summary"]))
    generator = report.get("generator", "")
    st.caption(f"Report by `{generator}`" + (" (offline stand-in)" if views.is_stand_in(generator) else ""))
    st.subheader("Findings")
    for i, finding in enumerate(report["findings"], start=1):
        with st.expander(f"{i}. {views.plain(finding['summary'])}"):
            st.markdown(views.plain(finding["explanation"]))
            st.caption("Evidence: " + ", ".join(f"`{c}`" for c in finding["chunk_ids"]))
else:
    st.info("This community has no report yet; the community worker writes one after it re-detects communities.")

st.subheader("Members")
st.dataframe(
    pd.DataFrame(detail["members"], columns=["name", "type", "degree", "id"]).rename(
        columns={"name": "Name", "type": "Type", "degree": "Degree", "id": "Entity id"}
    ),
    hide_index=True,
)
