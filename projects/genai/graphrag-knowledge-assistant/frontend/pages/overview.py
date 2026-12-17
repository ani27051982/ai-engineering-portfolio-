# Author: Animesh Kumar Dubey

"""Overview: readiness, which components are stand-ins, the size of the graph and the latest evaluation."""

from __future__ import annotations

import altair as alt
import streamlit as st

from kg_ui import state, views
from kg_ui.client import ApiError

st.title("Knowledge Graph Explorer")
st.caption(
    "GraphRAG over a synthetic engineering wiki: extracted entities and relations, hierarchical "
    "communities with reports, and naive, local, global and routed answers with validated citations."
)

ready = state.read_or_stop("ready")
if ready.get("ready"):
    st.success(f"The API is ready (graph revision {ready.get('graph_revision')}).")
else:
    st.error("The API is up but its graph store is not reachable, so answers will fail.")

stand_ins = views.stand_in_components(ready)
if stand_ins:
    st.info(
        "Offline stand-ins are in use for: "
        + ", ".join(f"{c} (`{ready[c]}`)" for c in stand_ins)
        + ". Answers are extractive and deterministic; set OPENAI_API_KEY or ANTHROPIC_API_KEY on the API "
        "to use a model.",
        icon=":material/science:",
    )

documents = state.read_or_stop("documents")
entities = state.read_or_stop("entities", "", None, 500)
communities = state.read_or_stop("communities", None)
try:
    report = state.read("evaluation")
except ApiError:
    report = None

levels = sorted({c["level"] for c in communities})
cols = st.columns(4)
cols[0].metric(
    "Documents", len(documents), help=f"{sum(d['indexed'] for d in documents)} indexed at their current hash"
)
cols[1].metric("Entities", f"{len(entities)}+" if len(entities) >= 500 else len(entities))
cols[2].metric(
    "Communities",
    len(communities),
    help=", ".join(f"level {lv}: {sum(c['level'] == lv for c in communities)}" for lv in levels),
)
auto = (report or {}).get("overall", {}).get("auto")
if auto:
    cols[3].metric(
        "Routed fact recall",
        f"{auto['fact_recall']:.3f}",
        help=f"From the API's evaluation report: {auto['questions']} labelled questions, generator "
        f"{report.get('generator')}. See the Evaluation page.",
    )
else:
    cols[3].metric("Routed fact recall", "n/a", help="The API has no evaluation report.")

left, right = st.columns([3, 2])
with left:
    st.subheader("Components")
    st.dataframe(views.components_frame(ready), hide_index=True)
    st.subheader("Most connected entities")
    st.dataframe(views.entities_frame(entities[:10]), hide_index=True)
with right:
    st.subheader("Entities by type")
    counts = views.type_counts(entities)
    if counts.empty:
        st.info("The graph has no entities yet: add documents and re-index.")
    else:
        chart = (
            alt.Chart(counts)
            .mark_bar(color="#0f766e")
            .encode(
                x=alt.X("Entities:Q", title="Entities"),
                y=alt.Y("Type:N", sort="-x", title=None),
                tooltip=["Type", "Entities"],
            )
        )
        st.altair_chart(chart, width="stretch")
