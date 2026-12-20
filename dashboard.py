"""Streamlit entry point. Start from the project root."""
import streamlit as st
from pymongo.errors import PyMongoError
from ui import benchmark, accuracy, alerts, database, overview
from ui.common import progress

st.set_page_config(page_title="HeatWatch | NYC", layout="wide")
st.sidebar.title("HeatWatch")
page = st.sidebar.radio("Explore", ["Overview", "Alerts", "HyperLogLog++ Evaluation"])
st.sidebar.caption("NYC 311 · Heating and hot water")
st.title(page)


@st.fragment(run_every=2)
def live():
    try:
        run, frame = database.latest()
        if run is None:
            st.info("Waiting for the first stream.")
            return
        progress(run, frame)
        if not frame.empty:
            if page == "Overview":
                overview.render(frame, run["_id"])
            else:
                alerts.render(frame, run["_id"])
    except PyMongoError:
        st.error("Cannot read the stream. Check MongoDB connectivity.")


if page == "HyperLogLog++ Evaluation":
    try:
        if st.button("Refresh evaluation"):
            database.accuracy_data.clear()
        benchmark.render()
        st.divider()
        st.subheader("Counting accuracy")
        accuracy.render()
    except PyMongoError:
        st.error("Cannot read evaluation results. Check MongoDB connectivity.")
else:
    live()
