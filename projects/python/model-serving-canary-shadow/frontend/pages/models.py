# Author: Animesh Kumar Dubey

"""Model versions: the registry with each version's stage, offline metrics and release history."""

from __future__ import annotations

import altair as alt
import streamlit as st

from release_ui import state, views
from release_ui.client import ApiError

st.title("Model versions")
st.caption("Registered versions, their stage in the release flow and the metrics stored at registration.")
state.require_token()

try:
    models = state.read("models")
    router = state.read("router")
except ApiError as exc:
    state.show_error(exc)
    st.stop()

table = views.version_stages(models, router)
if table.empty:
    st.info("The registry is empty. Train and register models with `make train` or the seed job.")
    st.stop()

st.dataframe(
    table,
    hide_index=True,
    column_config={
        "accuracy": st.column_config.NumberColumn("accuracy", format="%.3f"),
        "roc_auc": st.column_config.NumberColumn("ROC AUC", format="%.4f"),
        "f1": st.column_config.NumberColumn("F1", format="%.4f"),
        "test_rows": st.column_config.NumberColumn("held out rows"),
        "created_at": st.column_config.TextColumn("registered at"),
    },
)

scored = table.dropna(subset=["roc_auc"])
if not scored.empty:
    st.markdown("**Held out metrics by version**")
    long = scored.melt(
        id_vars=["version", "stage"],
        value_vars=["accuracy", "roc_auc", "f1"],
        var_name="metric",
        value_name="value",
    ).dropna()
    low = max(0.0, float(long["value"].min()) - 0.02)
    chart = (
        alt.Chart(long)
        .mark_bar()
        .encode(
            x=alt.X("value:Q", scale=alt.Scale(domain=[low, 1.0]), title=None),
            y=alt.Y("version:N", title=None, sort="-y"),
            yOffset="metric:N",
            color=alt.Color(
                "metric:N",
                scale=alt.Scale(range=["#93c5fd", "#2563eb", "#1e3a8a"]),
                legend=alt.Legend(orient="bottom"),
            ),
            tooltip=["version", "stage", "metric", alt.Tooltip("value:Q", format=".4f")],
        )
        .properties(height=max(120, 60 * len(scored)))
    )
    st.altair_chart(chart, width="stretch")
    st.caption("The x axis starts near the lowest value so small differences are visible.")

history = models.get("production_history") or []
st.markdown(
    f"**Production history** (rollback stack, oldest first): "
    f"{' → '.join(history + [models.get('production_version') or 'none'])}"
)

st.subheader("Release audit")
audit = views.audit_table(models)
if audit.empty:
    st.caption(
        "The audit trail is recorded by the Postgres registry (`DATABASE_URL` set on the "
        "gateway). This gateway uses a registry without one."
    )
else:
    st.dataframe(audit, hide_index=True, width="stretch")

with st.expander("Training parameters"):
    for v in models.get("versions", []):
        st.markdown(f"**{v['version']}**: {v.get('description', '')}")
        st.json(v.get("params") or {}, expanded=False)
