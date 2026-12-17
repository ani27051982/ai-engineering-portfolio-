# Author: Animesh Kumar Dubey

"""Prediction playground: send one row to /predict and see which version answered and why."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import streamlit as st

from release_ui import state, views
from release_ui.client import ApiError

SAMPLE = Path(__file__).resolve().parents[1] / "release_ui" / "sample_row.json"

st.title("Prediction playground")
st.caption(
    "Calls the public `POST /predict` endpoint. Requests made here are real traffic: they are "
    "logged and count toward the comparison window."
)

if "features_text" not in st.session_state:
    st.session_state["features_text"] = ""

left, right = st.columns([3, 2], gap="large")
with left:
    if st.button(
        "Load the sample row", help="One row of the public scikit-learn breast cancer dataset (30 features)."
    ):
        st.session_state["features_text"] = json.dumps(json.loads(SAMPLE.read_text())["features"])
    st.text_area(
        "Features",
        key="features_text",
        height=120,
        placeholder="[12.75, 16.7, 82.51, ...] or comma separated numbers",
    )
    request_id = st.text_input(
        "Request id (X-Request-ID)",
        value="playground-1",
        help="The canary split hashes this id, so the same id always gets the same version.",
    )
    send = st.button("Predict", type="primary")

with right:
    if send:
        try:
            features = views.parse_features(st.session_state["features_text"])
        except ValueError as exc:
            st.error(f"Invalid features: {exc}")
        else:
            try:
                result = state.client().predict(features, request_id.strip() or None)
            except ApiError as exc:
                state.show_error(exc)
            else:
                st.metric(
                    "Prediction",
                    "class 1 (benign)" if result["prediction"] == 1 else "class 0 (malignant)",
                    border=True,
                )
                c1, c2 = st.columns(2)
                c1.metric("P(class 1)", f"{result['probability']:.4f}")
                c2.metric("Answered by", result["model_version"])
                st.caption(f"Route `{result['route']}`, request id `{result['request_id']}`.")
                with st.expander("Raw response"):
                    st.json(result)
    else:
        st.info("Load the sample row or paste your own, then press Predict.")

st.divider()
st.subheader("Where would these callers go?")
st.caption(
    "Sends the row once per request id and shows the version that answered. With a canary, "
    "the split is sticky: repeating an id returns the same version."
)
ids_text = st.text_area("Request ids, one per line", value="alice\nbob\ncarol\ndave\nerin", height=130)
if st.button("Route these ids"):
    try:
        features = views.parse_features(st.session_state["features_text"])
    except ValueError as exc:
        st.error(f"Invalid features: {exc}")
    else:
        rows = []
        try:
            with state.client() as c:
                for rid in views.request_ids(ids_text):
                    r = c.predict(features, rid)
                    rows.append(
                        {
                            "request id": rid,
                            "version": r["model_version"],
                            "route": r["route"],
                            "probability": r["probability"],
                        }
                    )
        except ApiError as exc:
            state.show_error(exc)
        if rows:
            st.dataframe(pd.DataFrame(rows), hide_index=True)
            state.invalidate()
