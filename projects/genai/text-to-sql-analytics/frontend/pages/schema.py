# Author: Animesh Kumar Dubey

"""Schema explorer: tables, columns with known values, joins, governed metrics and verified examples."""

from __future__ import annotations

import streamlit as st

from sql_ui import state, views

st.title("Schema explorer")
schema = state.read_or_stop("schema")
warehouse = schema.get("warehouse") or {}
st.caption(
    f"Semantic layer version {schema.get('version')}, data from {schema.get('data_starts')} to "
    f"{schema.get('as_of_date')}. Warehouse: {warehouse.get('backend')}, data version {warehouse.get('data_version')}."
)

tables = schema.get("tables") or []
if not tables:
    st.info("The semantic layer lists no tables.")
    st.stop()

tab_tables, tab_metrics, tab_joins, tab_examples = st.tabs(["Tables", "Metrics and definitions", "Joins", "Examples"])
with tab_tables:
    st.dataframe(views.tables_frame(schema), hide_index=True)
    names = [t["name"] for t in tables]
    name = st.selectbox("Columns of", names)
    table = next(t for t in tables if t["name"] == name)
    st.markdown(f"**{table['name']}** ({table.get('grain')}): {table.get('description')}")
    st.dataframe(views.columns_frame(table, schema.get("values") or {}), hide_index=True)
    regions = (schema.get("tenancy") or {}).get("regions") or []
    if table.get("tenant_scoped"):
        st.caption(f"Region scoped: callers limited to one store region ({', '.join(regions)}) only see its rows.")
with tab_metrics:
    st.dataframe(views.metrics_frame(schema), hide_index=True)
    st.subheader("Definitions")
    st.dataframe(
        views.definitions_frame([{**d, "kind": "definition"} for d in schema.get("definitions") or []]),
        hide_index=True,
    )
with tab_joins:
    st.dataframe(views.relationships_frame(schema), hide_index=True)
with tab_examples:
    examples = schema.get("examples") or []
    st.caption(f"{len(examples)} verified question and SQL pairs, retrieved by the schema index as few-shot examples.")
    for e in examples:
        with st.expander(e["question"]):
            st.code(e["sql"], language="sql")
