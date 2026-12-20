"""Keep page choices separate from temporary Streamlit widget keys."""
import streamlit as st


def remember(name, value):
    st.session_state["saved_" + name] = value
    return value


def follow_latest(run_id):
    saved = st.session_state.get("saved_follow", True)
    return remember("follow", st.checkbox("Follow latest reporting day", saved,
                                          key="follow-" + run_id))


def period(run_id):
    options = ["All days", "Latest day", "Choose date"]
    saved = st.session_state.get("saved_period", options[0])
    return remember("period", st.radio("Period", options, index=options.index(saved),
                                      horizontal=True, key="period-" + run_id))


def reporting_day(page, days, run_id):
    name = page + "_day"
    saved = st.session_state.get("saved_" + name)
    index = days.index(saved) if saved in days else 0
    return remember(name, st.selectbox("Reporting day", days, index=index,
                                       key=page + "-date-" + run_id))
