from ui import preferences
import streamlit as st
from ui.common import metrics, table


def render(df, run_id):
    st.caption("A ZIP code is flagged at 10 or more estimated reporting addresses and at least "
               "twice its average over seven previous reporting days. Counts can change during replay.")
    days = sorted(df.day.unique(), reverse=True)
    selection = preferences.period(run_id)
    if selection != "All days":
        day = days[0] if selection == "Latest day" else preferences.reporting_day(
            "alerts", days, run_id)
        df = df[df.day == day]
    flags = df[df.alert].copy()
    metrics(("Flagged ZIP-days", len(flags)), ("Flagged ZIP codes", flags["zip"].nunique()),
            ("Reports on flagged ZIP-days", f"{flags.reports.sum():,}"))
    if flags.empty:
        if df.prior_days.max() < 7:
            st.info(f"Building the baseline. The longest available history for this selection "
                    f"is {df.prior_days.max()} of 7 prior reporting days.")
        else:
            st.info("No ZIP codes have crossed both thresholds for this selection.")
        return
    flags["times_average"] = flags.addresses / flags.previous_avg
    flags = flags.sort_values(["day", "addresses"], ascending=False)
    st.subheader("Most recent complaint spikes")
    table(flags[["day", "zip", "reports", "addresses", "previous_avg", "times_average"]]
          .round(2), "alerts")
    st.caption("A flag indicates unusually broad reporting. It does not confirm an outage.")
