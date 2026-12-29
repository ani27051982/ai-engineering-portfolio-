# Author: Animesh Kumar Dubey

"""Entities: search by name or alias, then an entity's neighbourhood graph, relations, claims and communities."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from kg_ui import state, views
from kg_ui.client import ApiError

SEARCH_LIMIT = 100
MAX_SECOND_HOP = 12  # neighbours whose own relations are fetched for the two-hop view


def _open(entity_id: str) -> None:
    st.session_state["entity_id"] = entity_id


st.title("Entities")
everything = state.read_or_stop("entities", "", None, 500)
types = views.type_counts(everything)["Type"].tolist()

left, right = st.columns([3, 1])
query = left.text_input("Search by name or alias", key="entity_q", placeholder="e.g. Ledger, Payments, INC-2041")
entity_type = right.selectbox("Type", types, index=None, key="entity_type", placeholder="Any type")
results = state.read_or_stop("entities", query.strip(), entity_type, SEARCH_LIMIT)
names = {e["id"]: f"{e['name']} ({e['type'].lower()})" for e in everything}
names.update({e["id"]: f"{e['name']} ({e['type'].lower()})" for e in results})

if not results:
    st.info("No entity matches. Try part of a name or an alias, or clear the type filter.")
else:
    st.caption(f"{len(results)} match{'es' if len(results) != 1 else ''}, most connected first")
    with st.expander("Matches", expanded=bool(query.strip())):
        st.dataframe(views.entities_frame(results), hide_index=True)

options = [e["id"] for e in results]
wanted = st.session_state.get("entity_id") or st.query_params.get("entity")
if wanted and wanted not in options:
    options.insert(0, wanted)
if not options:
    st.stop()
if st.session_state.get("entity_id") not in options:
    st.session_state["entity_id"] = wanted if wanted in options else options[0]
selected = st.selectbox("Entity", options, key="entity_id", format_func=lambda i: names.get(i, i))
st.query_params["entity"] = selected

try:
    entity = state.read("entity", selected)
except ApiError as exc:
    if exc.not_found:
        st.warning(f"Entity `{selected}` is not in the graph (it may have been merged or removed by a re-index).")
    else:
        state.show_error(exc)
    st.stop()

st.header(views.plain(entity["name"]))
st.badge(entity["type"].lower(), color="green")
st.markdown(views.plain(entity.get("description") or ""))
if entity.get("aliases"):
    st.caption("Also called: " + views.plain(", ".join(entity["aliases"])))
cols = st.columns(4)
cols[0].metric("Degree", entity["degree"])
cols[1].metric("Relations", len(entity["neighbours"]))
cols[2].metric("Claims", len(entity["claims"]))
cols[3].metric("Communities", len(entity["communities"]))

st.subheader("Neighbourhood")
second = st.toggle(
    "Include second hop", key="second_hop", help=f"Adds the relations of up to {MAX_SECOND_HOP} neighbours."
)
second_hop: dict[str, dict] = {}
if second:
    neighbour_ids = list(dict.fromkeys(n["entity"]["id"] for n in entity["neighbours"]))[:MAX_SECOND_HOP]
    for nid in neighbour_ids:
        try:
            second_hop[nid] = state.read("entity", nid)
        except ApiError as exc:
            st.caption(f"Skipped `{nid}`: {exc.message}")
if entity["neighbours"]:
    st.graphviz_chart(views.neighbourhood_dot(entity, second_hop), width="stretch")
    neighbours = {n["entity"]["id"]: n["entity"].get("name") or n["entity"]["id"] for n in entity["neighbours"]}
    pick_col, button_col = st.columns([3, 1], vertical_alignment="bottom")
    target = pick_col.selectbox(
        "Explore a neighbour", list(neighbours), format_func=lambda i: neighbours[i], key="neighbour"
    )
    button_col.button("Open", on_click=_open, args=(target,), width="stretch")
else:
    st.info("This entity has no relations.")

relations_tab, claims_tab, communities_tab = st.tabs(["Relations", "Claims", "Communities"])
with relations_tab:
    st.dataframe(views.relations_frame(entity), hide_index=True)
with claims_tab:
    if entity["claims"]:
        st.dataframe(
            pd.DataFrame(entity["claims"]).rename(
                columns={"type": "Type", "description": "Claim", "chunk_id": "Chunk"}
            ),
            hide_index=True,
        )
    else:
        st.caption("No claims were extracted about this entity.")
with communities_tab:
    if entity["communities"]:
        try:
            titles = {c["id"]: c.get("title") or "" for c in state.read("communities", None)}
        except ApiError:
            titles = {}
        for c in sorted(entity["communities"], key=lambda c: c["level"]):
            st.markdown(f"- level {c['level']}: `{c['id']}` {views.plain(titles.get(c['id'], ''))}")
        st.caption("Their reports are on the Communities and reports page.")
    else:
        st.caption("This entity is in no community yet.")
