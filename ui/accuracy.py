import pandas as pd
import streamlit as st
from ui.common import BLUE, metrics, table
from ui.database import accuracy_data


def render():
    st.caption("Separate evaluation across the historical dataset")
    df = accuracy_data()
    if df.empty:
        st.info("No accuracy results in MongoDB yet.")
        return
    valid = df[df.actual > 0].copy()
    if valid.empty:
        st.info("No comparable ZIP-days.")
        return
    valid["error_pct"] = 100 * (valid.addresses - valid.actual).abs() / valid.actual
    valid = valid.rename(columns={"actual": "addresses_exact", "addresses": "addresses_spark"})
    st.caption("Full-year exact and HLL++ counts computed by Spark and stored in MongoDB.")
    metrics(("Comparable ZIP-days", f"{len(valid):,}"), ("Mean absolute % error", f"{valid.error_pct.mean():.3f}%"),
            ("Maximum error", f"{valid.error_pct.max():.2f}%"))
    st.subheader("Mean absolute percentage error by day")
    series = valid.groupby("day").error_pct.mean()
    series.index = pd.to_datetime(series.index)
    st.line_chart(series.sort_index(), color=BLUE)
    st.caption("Each ZIP-day has equal weight. Small exact counts can produce large percentage errors. Both counts use the same cleaned input and grouping.")
    table(valid.sort_values("error_pct", ascending=False).round(3), "hll-accuracy")


