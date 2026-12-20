from ui import preferences
import altair as alt
import pandas as pd
import streamlit as st
from ui.common import BLUE, GOLD, metrics, table


def render(df, run_id):
    dates = sorted(df.day.unique(), reverse=True)
    trend = df.groupby("day").reports.sum().sort_index()
    trend.index = pd.to_datetime(trend.index)
    st.subheader("Reports by complaint date")
    st.bar_chart(trend, color=BLUE)
    latest = dates[0]
    follow = preferences.follow_latest(run_id)
    day = latest if follow else preferences.reporting_day("overview", dates, run_id)
    st.subheader(day + (" · Partial day possible" if day == latest else ""))
    view = df[df.day == day].sort_values(["addresses", "reports"], ascending=False)
    metrics(("Reports", f"{view.reports.sum():,}"), ("Reporting ZIP codes", len(view)),
            ("Top ZIP by addresses", view.iloc[0]["zip"]), ("Flagged ZIP codes", int(view.alert.sum())))
    st.subheader("Top 10 ZIP codes by reporting addresses")
    top = view.head(10)
    chart = alt.Chart(top.melt(id_vars="zip", value_vars=["addresses", "reports"])).mark_bar().encode(
        x=alt.X("value:Q", title="Count"),
        y=alt.Y("zip:N", sort=top["zip"].tolist(), title="ZIP code"),
        yOffset="variable:N",
        color=alt.Color("variable:N", title=None, scale=alt.Scale(range=[BLUE, GOLD])),
        tooltip=["zip:N", "variable:N", "value:Q"]
    ).properties(height=350)
    st.altair_chart(chart, use_container_width=True)
    st.caption("Address counts are HLL++ estimates. Multiple complaints can come from one address. A complaint does not confirm an outage.")
    table(view[["day", "zip", "reports", "addresses", "alert"]], "reports-" + day)
    st.subheader("Recently updated ZIP-days")
    recent = df.sort_values(["batch_id", "reports"], ascending=False).head(30)
    st.dataframe(recent[["day", "zip", "reports", "addresses", "batch_id"]], hide_index=True)
